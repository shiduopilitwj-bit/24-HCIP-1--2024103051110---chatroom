"""认证与会话服务。

核心设计（F1 / F2）：
1. 昵称去重使用 Redis SADD 单条命令原子占位，绝不“先 GET 再 SET”，
   并发下只有 1 个请求能返回 1，其余返回 0；
2. 昵称唯一与“可再次登录”并存：已注册的昵称只要当前不在线（已登出或超过
   ACTIVE_TTL 无活动）就允许再次登录；仍在线则拒绝，避免顶号与冒用。
   判定与登记在线、签发令牌合并在同一段 Lua 脚本中原子完成；
3. 登录成功后签发随机 Token，写入 chat:token:<token>（TTL 1800 秒），
   同时登记在线集合与活跃时间；
4. MySQL 账号表与审计日志通过异步 Worker 写入，请求内不跨库双写；
5. 每次已认证请求都会对 Token 做滑动续期（EXPIRE），
   30 分钟无操作后 Token 自动消失，前端下一次请求即被要求重新登录。
"""

import logging
import secrets
import threading
import time

from config import Config
from db import get_redis
from services import archive_worker, online_service

logger = logging.getLogger(__name__)

# 登录/注册原子脚本：
#   KEYS[1] = chat:nicknames（昵称注册表）
#   KEYS[2] = chat:active（最后活跃时间）
#   KEYS[3] = chat:online（在线集合）
#   KEYS[4] = chat:token:<token>（本次签发的会话令牌）
#   ARGV[1] = 昵称
#   ARGV[2] = 当前时间戳（秒）
#   ARGV[3] = 活跃有效期（ACTIVE_TTL，秒）
#   ARGV[4] = 令牌有效期（TOKEN_TTL，秒）
# 返回 {1, 1} 首次注册成功 / {1, 0} 老用户再次登录成功 / {0, 0} 昵称在线占用被拒绝。
#
# 为什么要用 Lua：
#   “SADD 判重 → 查活跃时间 → 登记在线 → 签发令牌” 必须是原子的。
#   如果拆成多次命令，两个并发请求可能同时看到“昵称已注册但尚未标记在线”，
#   从而双双放行，破坏“同一昵称同一时刻只有一个登录”的约束。
LOGIN_LUA = """
local added = redis.call('SADD', KEYS[1], ARGV[1])
if added == 0 then
    local ts = redis.call('HGET', KEYS[2], ARGV[1])
    if ts then
        local idle = tonumber(ARGV[2]) - tonumber(ts)
        if idle < tonumber(ARGV[3]) then
            return {0, 0}
        end
    end
end
redis.call('SADD', KEYS[3], ARGV[1])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('SET', KEYS[4], ARGV[1], 'EX', tonumber(ARGV[4]))
return {1, added}
"""

_login_script = None
_login_script_lock = threading.Lock()


def _get_login_script():
    """惰性注册登录脚本（双重检查加锁），redis-py 内部优先走 EVALSHA。"""
    global _login_script
    if _login_script is None:
        with _login_script_lock:
            if _login_script is None:
                _login_script = get_redis().register_script(LOGIN_LUA)
    return _login_script


def login(nickname, ip):
    """昵称登录（首次登录即注册，老用户可再次登录）。

    规则：
      1) 昵称未被注册 → 注册并登录；
      2) 昵称已注册且当前不在线（已登出，或超过 ACTIVE_TTL 无活动）→ 允许再次登录；
      3) 昵称已注册且仍在线 → 拒绝，避免顶号与冒用。

    返回：{"ok": True, "token": ..., "nickname": ..., "is_new": bool}
      或  {"ok": False, "error": "..."}
    """
    nickname = (nickname or "").strip()
    if not nickname:
        return {"ok": False, "error": "请输入昵称"}
    if len(nickname) > Config.NICKNAME_MAX_LEN:
        return {"ok": False, "error": "昵称长度需为 1~%d 个字符" % Config.NICKNAME_MAX_LEN}

    token = secrets.token_urlsafe(32)
    now = time.time()

    # 单条 Lua 脚本原子完成：昵称占位判定 + 在线占用判定 + 登记在线/活跃 + 签发令牌。
    # SADD 返回 1 表示首次注册（昵称唯一性由单条命令保证，并发下只有一个请求能拿到 1）。
    result = _get_login_script()(
        keys=[
            Config.NICKNAMES_KEY,
            Config.ACTIVE_KEY,
            Config.ONLINE_KEY,
            Config.TOKEN_KEY_PREFIX + token,
        ],
        args=[nickname, now, Config.ACTIVE_TTL, Config.TOKEN_TTL],
    )
    allowed, is_new = int(result[0]), int(result[1])
    if allowed != 1:
        return {"ok": False, "error": "该昵称正在使用中，请稍后再试或更换一个"}

    # 账号与审计事件交给后台 Worker 归档（事件同步模式）
    archive_worker.enqueue("account", {"nickname": nickname})
    archive_worker.enqueue("audit", {"nickname": nickname, "action": "LOGIN", "ip": ip})

    return {"ok": True, "token": token, "nickname": nickname, "is_new": bool(is_new)}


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
