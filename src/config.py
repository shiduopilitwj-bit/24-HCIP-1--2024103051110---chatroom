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

    # ---------- AI 助手（大模型 API，兼容 OpenAI 格式） ----------
    # 密钥只能来自 .env，未配置时 AI 功能自动降级
    AI_API_KEY = os.getenv("AI_API_KEY", "")
    AI_BASE_URL = os.getenv("AI_BASE_URL", "https://api.deepseek.com/v1")
    AI_MODEL = os.getenv("AI_MODEL", "deepseek-chat")
    AI_BOT_NAME = os.getenv("AI_BOT_NAME", "AI助手")
    # 触发前缀（不区分大小写）
    AI_TRIGGER_PREFIX = "@ai"
    # 冷却限流：同一用户每 15 秒最多触发一次 AI 回复
    AI_COOLDOWN_KEY_PREFIX = "chat:ai_cooldown:"
    AI_COOLDOWN_SECONDS = _to_int("AI_COOLDOWN_SECONDS", 15)
    # 调用大模型的超时时间（秒）
    AI_TIMEOUT = _to_int("AI_TIMEOUT", 15)
    # 作为上下文传入的最近聊天记录条数
    AI_CONTEXT_SIZE = _to_int("AI_CONTEXT_SIZE", 10)
    # AI 回复长度上限（字）
    AI_MAX_REPLY_LEN = _to_int("AI_MAX_REPLY_LEN", 250)
