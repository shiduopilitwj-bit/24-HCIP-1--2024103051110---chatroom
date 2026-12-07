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


class Config:
    """全局配置项（全部来源于 .env）。"""

    BASE_DIR = BASE_DIR

    # ---------- Flask ----------
    SECRET_KEY = os.getenv("SECRET_KEY", "dev-only-secret")
    DEBUG = os.getenv("FLASK_DEBUG", "0") == "1"
    PORT = _to_int("CHAT_PORT", 5001)
    TOKEN_COOKIE_NAME = "chat_token"

    # ---------- MySQL ----------
    MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = _to_int("MYSQL_PORT", 3306)
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
    MYSQL_DB = os.getenv("MYSQL_DB", "chat_room")
    MYSQL_POOL_SIZE = _to_int("MYSQL_POOL_SIZE", 8)

    # ---------- Redis ----------
    REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
    REDIS_PORT = _to_int("REDIS_PORT", 6379)
    REDIS_DB = _to_int("REDIS_DB", 0)
    REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")

    # ---------- 业务参数 ----------
    # 会话令牌有效期：30 分钟（每次请求滑动续期）
    TOKEN_TTL = _to_int("TOKEN_TTL", 1800)
    # 在线活跃阈值：10 分钟无活动视为离线
    ACTIVE_TTL = _to_int("ACTIVE_TTL", 600)

    # Redis Key
    NICKNAMES_KEY = "chat:nicknames"
    TOKEN_KEY_PREFIX = "chat:token:"
    HOT_MSGS_KEY = "chat:hot_msgs"
    ONLINE_KEY = "chat:online"
    ACTIVE_KEY = "chat:active"
    LIMIT_KEY_PREFIX = "chat:limit:"
    # 归档安全队列（Redis List，可靠投递模式）
    ARCHIVE_QUEUE_KEY = "chat:archive_queue"
    ARCHIVE_PROCESSING_KEY = "chat:archive_processing"
    # 热窗口回源互斥锁（防止并发缓存击穿）
    REFILL_LOCK_KEY = "chat:lock:refill"
    REFILL_LOCK_TTL = 3

    # 热窗口容量与读取条数
    HOT_MSGS_MAX = 200
    RECENT_LIMIT = 20
    HISTORY_PAGE_SIZE = 20

    # 限流与内容长度
    RATE_LIMIT_SECONDS = 120
    CONTENT_MAX_LEN = 500
    NICKNAME_MAX_LEN = 32
