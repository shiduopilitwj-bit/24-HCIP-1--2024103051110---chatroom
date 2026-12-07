"""认证与会话服务。

核心设计（F1 / F2）：
1. 昵称去重使用 Redis SADD 单条命令原子占位，绝不“先 GET 再 SET”，
   并发下只有 1 个请求能返回 1，其余返回 0 被拒绝；
2. 登录成功后签发随机 Token，写入 chat:token:<token>（TTL 1800 秒），
   同时登记在线集合与活跃时间；
3. MySQL 账号表与审计日志通过异步 Worker 写入，请求内不跨库双写；
4. 每次已认证请求都会对 Token 做滑动续期（EXPIRE），
   30 分钟无操作后 Token 自动消失，前端下一次请求即被要求重新登录。
"""

import logging
import secrets
import time

from config import Config
from db import get_redis
from services import archive_worker, online_service

logger = logging.getLogger(__name__)


def login(nickname, ip):
    """昵称登录（登录即注册）。

    返回：{"ok": True, "token": ..., "nickname": ...}
      或  {"ok": False, "error": "..."}
    """
    nickname = (nickname or "").strip()
    if not nickname:
        return {"ok": False, "error": "请输入昵称"}
    if len(nickname) > Config.NICKNAME_MAX_LEN:
        return {"ok": False, "error": "昵称长度需为 1~%d 个字符" % Config.NICKNAME_MAX_LEN}

    r = get_redis()

    # 原子占位：SADD 返回 1 表示占位成功，返回 0 表示昵称已存在。
    # 单条命令完成“判断 + 写入”，天然规避并发竞态。
    if r.sadd(Config.NICKNAMES_KEY, nickname) != 1:
        return {"ok": False, "error": "该昵称已被占用，请更换一个"}

    token = secrets.token_urlsafe(32)
    pipe = r.pipeline()
    pipe.set(Config.TOKEN_KEY_PREFIX + token, nickname, ex=Config.TOKEN_TTL)
    pipe.sadd(Config.ONLINE_KEY, nickname)
    pipe.hset(Config.ACTIVE_KEY, nickname, time.time())
    pipe.execute()

    # 账号与审计事件交给后台 Worker 归档（事件同步模式）
    archive_worker.enqueue("account", {"nickname": nickname})
    archive_worker.enqueue("audit", {"nickname": nickname, "action": "LOGIN", "ip": ip})

    return {"ok": True, "token": token, "nickname": nickname}


def resolve_session(token, touch=True):
    """根据 Token 解析当前登录昵称；touch=True 时滑动续期并刷新活跃时间。"""
    if not token:
        return None

    r = get_redis()
    key = Config.TOKEN_KEY_PREFIX + token
    nickname = r.get(key)
    if not nickname:
        return None

    if touch:
        pipe = r.pipeline()
        pipe.expire(key, Config.TOKEN_TTL)
        pipe.sadd(Config.ONLINE_KEY, nickname)
        pipe.hset(Config.ACTIVE_KEY, nickname, time.time())
        pipe.execute()

    return nickname


def logout(token, ip):
    """登出：删除 Token，立即清理在线状态，并异步记录审计日志。

    注意：昵称在 chat:nicknames 中永久保留（账号语义，登录即注册），
    登出只结束会话，不释放昵称。
    """
    if not token:
        return

    r = get_redis()
    key = Config.TOKEN_KEY_PREFIX + token
    nickname = r.get(key)

    pipe = r.pipeline()
    pipe.delete(key)
    if nickname:
        pipe.srem(Config.ONLINE_KEY, nickname)
        pipe.hdel(Config.ACTIVE_KEY, nickname)
    pipe.execute()

    if nickname:
        archive_worker.enqueue(
            "audit", {"nickname": nickname, "action": "LOGOUT", "ip": ip}
        )
