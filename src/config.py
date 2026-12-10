"""配置加载层。

============================================================================
一、职责
============================================================================
集中管理所有数据库连接信息、密钥、Redis Key 名与业务阈值。
业务代码只读 Config 的属性，不直接调用 os.getenv，避免配置散落各处。

============================================================================
二、配置来源与密钥安全
============================================================================
- 唯一来源：项目根目录的 .env（由 python-dotenv 加载）。
- .env 已被 .gitignore 忽略，不会进入 Git 仓库；仓库里只有模板 .env.example，
  其中的密码与密钥位必须留空。
- 代码中不允许出现任何硬编码的密码、主机地址或 API 密钥。
- 留空即降级：例如未配置大模型密钥时，AI 功能自动降级而不是报错。

============================================================================
三、数据库相关配置一览
============================================================================
MySQL（权威持久层）：MYSQL_HOST / MYSQL_PORT / MYSQL_USER / MYSQL_PASSWORD /
                     MYSQL_DB / MYSQL_POOL_SIZE
Redis（实时层）    ：REDIS_HOST / REDIS_PORT / REDIS_DB / REDIS_PASSWORD
Redis Key 命名     ：统一使用 chat: 前缀，集中定义在本文件，避免字符串散落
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

    # ---------- MySQL（权威持久层）----------
    # 主机地址：本机部署用 127.0.0.1；注意不要写 localhost，
    # 否则 pymysql 可能走 Unix Socket，Windows 下会连不上
    MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
    # 端口：MySQL 默认 3306
    MYSQL_PORT = _to_int("MYSQL_PORT", 3306)
    # 登录用户名
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    # 登录密码：只允许来自 .env，禁止写进代码或 .env.example
    MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
    # 数据库名：由 sql/init.sql 创建
    MYSQL_DB = os.getenv("MYSQL_DB", "chat_room")
    # 连接池容量：db.py 的 MySQLPool 按此上限创建连接，默认 8 条
    MYSQL_POOL_SIZE = _to_int("MYSQL_POOL_SIZE", 8)

    # ---------- Redis（实时缓存与状态层）----------
    # 主机地址
    REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
    # 端口：Redis 默认 6379
    REDIS_PORT = _to_int("REDIS_PORT", 6379)
    # 逻辑库编号：默认 0；测试时会临时改用其他库，避免污染正式数据
    REDIS_DB = _to_int("REDIS_DB", 0)
    # 密码：本机未设置密码时留空，db.py 会把空串转成 None
    REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")

    # ---------- 业务参数 ----------
    # 会话令牌有效期：30 分钟（每次请求滑动续期）
    TOKEN_TTL = _to_int("TOKEN_TTL", 1800)
    # 在线活跃阈值：10 分钟无活动视为离线
    ACTIVE_TTL = _to_int("ACTIVE_TTL", 600)

    # ---------- Redis Key（统一 chat: 前缀，集中定义避免字符串散落）----------
    # 已注册昵称集合（Set，永不过期）：用 SADD 原子占位实现昵称唯一
    NICKNAMES_KEY = "chat:nicknames"
    # 会话令牌（String，TTL=TOKEN_TTL）：键为 token，值为昵称；每次请求滑动续期
    TOKEN_KEY_PREFIX = "chat:token:"
    # 消息热窗口（List，永不过期）：最新消息在表头，写入后必须 LTRIM 0 199
    HOT_MSGS_KEY = "chat:hot_msgs"
    # 在线用户集合（Set）：登录加入、登出移除
    ONLINE_KEY = "chat:online"
    # 最后活跃时间（Hash，昵称 -> 时间戳）：超过 ACTIVE_TTL 视为离线
    ACTIVE_KEY = "chat:active"
    # 防刷屏限流键（String，TTL=RATE_LIMIT_SECONDS）：键为 昵称 + 内容 md5
    LIMIT_KEY_PREFIX = "chat:limit:"
    # 归档安全队列（Redis List，可靠投递模式）
    #   待归档队列：发送消息时 RPUSH 入队
    ARCHIVE_QUEUE_KEY = "chat:archive_queue"
    #   处理中队列：RPOPLPUSH 取出即登记；落库成功后 LREM 确认；
    #   进程重启时把残留任务搬回待归档队列，保证零丢失
    ARCHIVE_PROCESSING_KEY = "chat:archive_processing"
    # 热窗口回源互斥锁（String，SET NX EX）：防止并发缓存击穿
    REFILL_LOCK_KEY = "chat:lock:refill"
    REFILL_LOCK_TTL = 3

    # 热窗口容量与读取条数
    # 热窗口最多保留的消息条数（对应 LTRIM 0 199）
    HOT_MSGS_MAX = 200
    # 页面首屏与轮询展示的条数
    RECENT_LIMIT = 20
    # 历史分页每页条数（主键 id 游标分页）
    HISTORY_PAGE_SIZE = 20

    # 限流与内容长度
    # 同一昵称发送相同内容的最小间隔（秒）
    RATE_LIMIT_SECONDS = 120
    # 单条消息最大字数（与 messages.content 业务约束一致）
    CONTENT_MAX_LEN = 500
    # 昵称最大长度（与 accounts.nickname 的 VARCHAR(32) 保持一致）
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
