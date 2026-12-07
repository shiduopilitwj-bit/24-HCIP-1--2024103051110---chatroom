"""健康检查服务：向视图层暴露持久层可用性，避免视图层直接接触数据库模块。"""

from db import mysql_available, redis_available


def persistent_available():
    """MySQL 是否可用（用于页面“持久层降级”提示）。"""
    return mysql_available()


def realtime_available():
    """Redis 是否可用（实时层健康状态）。"""
    return redis_available()
