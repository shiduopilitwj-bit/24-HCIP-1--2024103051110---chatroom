"""在线状态服务：维护 chat:online 与 chat:active，实现 10 分钟无活动自动离线。

- chat:online (Set)：当前在线昵称集合；
- chat:active (Hash)：昵称 -> 最后活跃时间戳（秒级浮点）；
- 清理策略：每次查询在线列表时惰性清理 + 后台线程每 60 秒兜底清理。
"""

import logging
import threading
import time

from config import Config
from db import get_redis

logger = logging.getLogger(__name__)

ONLINE_KEY = Config.ONLINE_KEY
ACTIVE_KEY = Config.ACTIVE_KEY

_cleanup_started = False
_cleanup_lock = threading.Lock()


def mark_active(nickname):
    """刷新昵称的最后活跃时间。"""
    get_redis().hset(ACTIVE_KEY, nickname, time.time())


def add_online(nickname):
    """登录时加入在线集合并写入活跃时间（一次 Pipeline 完成）。"""
    r = get_redis()
    pipe = r.pipeline()
    pipe.sadd(ONLINE_KEY, nickname)
    pipe.hset(ACTIVE_KEY, nickname, time.time())
    pipe.execute()


def remove_online(nickname):
    """登出时立即清理在线集合与活跃记录（一次 Pipeline 完成）。"""
    r = get_redis()
    pipe = r.pipeline()
    pipe.srem(ONLINE_KEY, nickname)
    pipe.hdel(ACTIVE_KEY, nickname)
    pipe.execute()


def cleanup_inactive(threshold=None):
    """清理超过 threshold 秒无活动的用户，返回被清理的昵称列表。"""
    threshold = Config.ACTIVE_TTL if threshold is None else threshold
    r = get_redis()
    now = time.time()

    active = r.hgetall(ACTIVE_KEY)
    stale = []
    for nickname, ts in active.items():
        try:
            last_active = float(ts)
        except (TypeError, ValueError):
            last_active = 0.0
        if now - last_active > threshold:
            stale.append(nickname)

    # 在线集合中但没有活跃记录的成员，同样视为离线
    online = r.smembers(ONLINE_KEY)
    stale.extend([name for name in online if name not in active])

    unique_stale = sorted(set(stale))
    if not unique_stale:
        return []

    pipe = r.pipeline()
    for nickname in unique_stale:
        pipe.srem(ONLINE_KEY, nickname)
        pipe.hdel(ACTIVE_KEY, nickname)
    pipe.execute()
    logger.info("清理无活动用户: %s", ", ".join(unique_stale))
    return unique_stale


def get_online_snapshot():
    """返回在线人数与昵称列表（先做一次惰性清理）。"""
    cleanup_inactive()
    users = sorted(get_redis().smembers(ONLINE_KEY))
    return {"users": users, "count": len(users)}


def start_cleanup_thread(interval=60):
    """启动后台兜底清理线程（幂等）。"""
    global _cleanup_started
    with _cleanup_lock:
        if _cleanup_started:
            return
        _cleanup_started = True

    def _loop():
        while True:
            time.sleep(interval)
            try:
                cleanup_inactive()
            except Exception:
                logger.exception("在线用户后台清理失败")

    threading.Thread(target=_loop, name="online-cleanup", daemon=True).start()
