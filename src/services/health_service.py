"""健康检查与架构监控服务。

向视图层暴露持久层可用性与运行时指标，避免视图层直接接触数据库模块：
- persistent_available() / realtime_available()：用于页面“持久层降级”提示；
- metrics()：返回 Redis 热窗口长度、待归档队列长度、MySQL 已归档总数与持久层状态，
  供 /api/metrics 与聊天室右上角【架构监控】卡片展示。
"""

import time

from config import Config
from db import MySQLUnavailable, get_redis, mysql_available, query_one, redis_available


def persistent_available():
    """MySQL 是否可用（用于页面“持久层降级”提示）。"""
    return mysql_available()


def realtime_available():
    """Redis 是否可用（实时层健康状态）。"""
    return redis_available()


def _archived_total():
    """MySQL 已归档消息总数；MySQL 不可用时返回 None。"""
    try:
        row = query_one("SELECT COUNT(*) AS total FROM messages")
    except MySQLUnavailable:
        return None
    return int(row["total"]) if row else 0


def metrics():
    """采集架构监控指标（一次 Pipeline 读 Redis + 一次 MySQL 计数）。"""
    realtime_ok = realtime_available()
    hot_len = queue_len = processing_len = online_count = 0

    if realtime_ok:
        pipe = get_redis().pipeline()
        pipe.llen(Config.HOT_MSGS_KEY)
        pipe.llen(Config.ARCHIVE_QUEUE_KEY)
        pipe.llen(Config.ARCHIVE_PROCESSING_KEY)
        pipe.scard(Config.ONLINE_KEY)
        hot_len, queue_len, processing_len, online_count = pipe.execute()

    persistent_ok = persistent_available()
    archived_total = _archived_total() if persistent_ok else None
    if archived_total is None:
        persistent_ok = False

    return {
        "ok": True,
        # Redis 实时层
        "realtime_ok": realtime_ok,
        "hot_len": int(hot_len),
        "hot_max": Config.HOT_MSGS_MAX,
        "online_count": int(online_count),
        # 归档链路
        "archive_pending": int(queue_len),
        "archive_processing": int(processing_len),
        # MySQL 持久层
        "persistent_ok": persistent_ok,
        "archived_total": archived_total if archived_total is not None else 0,
        "updated_at": time.strftime("%H:%M:%S"),
    }
