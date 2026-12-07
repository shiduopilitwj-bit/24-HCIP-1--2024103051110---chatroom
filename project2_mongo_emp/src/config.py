"""配置加载层。

所有数据库连接信息与密钥统一从项目根目录的 .env 读取，
代码中不允许出现任何硬编码的密码或主机地址。
"""

import os

from dotenv import load_dotenv

# 项目根目录（src 的上一级）
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# load_dotenv 默认不覆盖已存在的环境变量，便于测试时用临时环境变量覆盖
load_dotenv(os.path.join(BASE_DIR, ".env"))


def _to_int(name, default):
    """安全地把环境变量转换为整数，非法值回退默认值。"""
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _to_bool(name, default=False):
    """把环境变量解析为布尔值（1/true/yes/on 视为真）。"""
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


class Config:
    """全局配置项（全部来源于 .env）。"""

    BASE_DIR = BASE_DIR

    # ---------- Flask ----------
    SECRET_KEY = os.getenv("SECRET_KEY", "dev-only-secret")
    DEBUG = os.getenv("FLASK_DEBUG", "0") == "1"
    PORT = _to_int("EMP_PORT", 5002)

    # ---------- MySQL（权威主数据）----------
    MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = _to_int("MYSQL_PORT", 3306)
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
    MYSQL_DB = os.getenv("MYSQL_DB", "emp_mgmt")
    MYSQL_POOL_SIZE = _to_int("MYSQL_POOL_SIZE", 16)

    # ---------- MongoDB（派生读库）----------
    MONGO_URI = os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017")
    MONGO_DB = os.getenv("MONGO_DB", "emp_mgmt")
    MONGO_TIMEOUT_MS = _to_int("MONGO_SERVER_SELECTION_TIMEOUT_MS", 3000)

    # ---------- Outbox 同步 Worker ----------
    WORKER_EMBEDDED = _to_bool("WORKER_EMBEDDED", False)
    WORKER_POLL_INTERVAL = float(os.getenv("WORKER_POLL_INTERVAL", "0.2") or 0.2)
    WORKER_BATCH_SIZE = _to_int("WORKER_BATCH_SIZE", 200)
    WORKER_MAX_RETRY = _to_int("WORKER_MAX_RETRY", 5)
    OPLOG_TTL_DAYS = _to_int("OPLOG_TTL_DAYS", 30)

    # ---------- 业务参数 ----------
    PAGE_SIZE = _to_int("PAGE_SIZE", 20)
    STATS_ONLY_ACTIVE = _to_bool("STATS_ONLY_ACTIVE", True)

    # ---------- 常量 ----------
    STATUS_ACTIVE = "在职"
    STATUS_LEFT = "离职"

    # 事件类型
    EVT_CREATED = "EMP_CREATED"
    EVT_UPDATED = "EMP_UPDATED"
    EVT_SOFT_DELETED = "EMP_SOFT_DELETED"
    EVT_RESTORED = "EMP_RESTORED"

    # Outbox 状态
    OUTBOX_PENDING = "PENDING"
    OUTBOX_DONE = "DONE"
    OUTBOX_FAILED = "FAILED"
