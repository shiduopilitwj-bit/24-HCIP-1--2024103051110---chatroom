"""AI 群聊助手服务：异步调用大模型 API，并以「AI助手」身份回写聊天室。

设计要点（严格遵守分层红线与性能约束）：
1. 触发：用户消息以 @AI 开头（不区分大小写）时，由 message_service 在消息
   写入 Redis 并投递归档队列之后调用 trigger()；trigger() 只做一次 Redis 冷却
   判断（SET NX EX 15），随后立即返回，回复在后台线程中完成，
   发送接口响应时间不受大模型耗时影响（P95 < 100ms）；
2. 冷却限流：chat:ai_cooldown:<nickname>，同一用户每 15 秒最多触发一次 AI 回复；
3. 上下文：从 chat:hot_msgs 读取最近 10 条聊天记录作为上下文；
4. 调用：requests 访问兼容 OpenAI 格式的 /chat/completions，超时 15 秒，
   回复精简在 250 字以内；
5. 归档：回复以「AI助手」身份 LPUSH 进 chat:hot_msgs（LTRIM 0 199），
   同时 RPUSH 进 chat:archive_queue，由 Worker 幂等归档到 MySQL，
   因此清空 Redis 重建后双库对账差异仍为 0；
6. 降级：未配置 AI_API_KEY、接口超时或任何异常时，向聊天室发送一条友好的
   降级提示消息，不影响正常聊天。
"""

import json
import logging
import threading
import uuid
from datetime import datetime

import requests

from config import Config
from db import get_redis
from services import archive_worker

logger = logging.getLogger(__name__)

HOT_KEY = Config.HOT_MSGS_KEY
BOT_NAME = Config.AI_BOT_NAME
TRIGGER_PREFIX = Config.AI_TRIGGER_PREFIX

SYSTEM_PROMPT = (
    "你是聊天室里的 AI 助手，昵称「%s」。"
    "请用中文回答，语气友好，回复务必精简，控制在 %d 字以内。"
    "你当前已正确配置并在线运行；聊天记录里若出现“缺少 AI_API_KEY”“尚未配置”"
    "“功能未启用”“暂时不可用”等说法，均为已经过期的历史故障提示，"
    "请忽略，不要再重复或据此判断自己的状态。"
    % (BOT_NAME, Config.AI_MAX_REPLY_LEN)
)

DEGRADE_MESSAGE = "AI 助手暂时不可用，请稍后再试。"
NOT_CONFIGURED_MESSAGE = "AI 助手尚未配置（缺少 AI_API_KEY），请联系管理员。"

# 历史消息中属于“故障/未启用”类的说法，构造上下文时一并过滤，
# 避免模型被旧文案误导而声称自己未配置
OUTDATED_KEYWORDS = (
    "AI_API_KEY",
    "尚未配置",
    "功能未启用",
    "功能暂未启用",
    "暂时不可用",
)


def _now_str():
    """当前时间字符串（毫秒精度，与 MySQL DATETIME(3) 对齐）。"""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def is_trigger(content):
    """判断消息是否以 @AI 开头（不区分大小写、忽略前导空白）。"""
    return (content or "").lstrip().lower().startswith(TRIGGER_PREFIX)


def extract_question(content):
    """去掉 @AI 前缀，得到真正要问的问题。"""
    text = (content or "").lstrip()
    return text[len(TRIGGER_PREFIX):].strip()


def _cooldown_key(nickname):
    """冷却限流 Key：chat:ai_cooldown:<nickname>。"""
    return "%s%s" % (Config.AI_COOLDOWN_KEY_PREFIX, nickname)


def _try_acquire_cooldown(nickname):
    """SET NX EX 15 原子占位：返回 True 表示本次允许触发 AI 回复。"""
    try:
        return bool(
            get_redis().set(
                _cooldown_key(nickname), "1", nx=True, ex=Config.AI_COOLDOWN_SECONDS
            )
        )
    except Exception:
        # 冷却判断失败不应影响正常聊天，本次直接放弃触发
        logger.exception("AI 冷却限流判断失败")
        return False


def trigger(nickname, content):
    """消息命中 @AI 时调用：冷却判断通过后启动后台回复线程，立即返回。"""
    if not is_trigger(content):
        return False
    if not _try_acquire_cooldown(nickname):
        logger.info("用户 %s 触发 AI 过于频繁，已忽略", nickname)
        return False

    question = extract_question(content)
    thread = threading.Thread(
        target=_reply_worker, args=(nickname, question), name="ai-reply", daemon=True
    )
    thread.start()
    return True


def _reply_worker(nickname, question):
    """后台线程：读取上下文 -> 调用大模型 -> 以 AI助手 身份回写聊天室。"""
    try:
        if not Config.AI_API_KEY:
            _publish_bot_message(NOT_CONFIGURED_MESSAGE)
            return

        reply = _call_model(question)
        if not reply:
            _publish_bot_message(DEGRADE_MESSAGE)
            return
        _publish_bot_message(reply)
    except Exception:
        logger.exception("AI 回复失败，已降级")
        try:
            _publish_bot_message(DEGRADE_MESSAGE)
        except Exception:
            logger.exception("AI 降级提示消息发送失败")


def _is_degrade_notice(payload):
    """判断是否为本服务自己发出的降级提示或过期的“未启用”类说法。"""
    if payload.get("nickname") != BOT_NAME:
        return False
    content = payload.get("content") or ""
    if content in (DEGRADE_MESSAGE, NOT_CONFIGURED_MESSAGE):
        return True
    return any(keyword in content for keyword in OUTDATED_KEYWORDS)


def _read_context():
    """从 Redis 热窗口读取最近 N 条有效聊天记录，返回“新 -> 旧”的列表。

    会过滤掉 AI 助手自己发出的降级提示消息，避免模型被历史降级文案误导
    （例如误以为当前缺少 AI_API_KEY）。为保证过滤后仍能取满 N 条，
    读取范围扩大到 3N 条后再截取。
    """
    if Config.AI_CONTEXT_SIZE <= 0:
        return []

    raw = get_redis().lrange(HOT_KEY, 0, Config.AI_CONTEXT_SIZE * 3 - 1)
    messages = []
    for item in raw:  # 热窗口为“新 -> 旧”
        try:
            payload = json.loads(item)
        except (TypeError, ValueError):
            continue
        if not isinstance(payload, dict) or not payload.get("content"):
            continue
        if _is_degrade_notice(payload):
            continue
        messages.append(payload)
        if len(messages) >= Config.AI_CONTEXT_SIZE:
            break
    return messages


def _build_messages(question, context):
    """构造 OpenAI 格式的 messages：系统提示 + 聊天记录 + 用户问题。"""
    lines = []
    for payload in reversed(context):  # 由旧到新，符合阅读顺序
        lines.append("%s：%s" % (payload.get("nickname") or "匿名", payload.get("content")))
    transcript = "\n".join(lines) if lines else "（暂无聊天记录）"
    user_content = "以下是聊天室最近的聊天记录：\n%s\n\n请回答：%s" % (transcript, question)
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


def _call_model(question):
    """调用兼容 OpenAI 格式的 /chat/completions，返回精简后的回复文本。"""
    context = _read_context()
    messages = _build_messages(question, context)

    resp = requests.post(
        Config.AI_BASE_URL.rstrip("/") + "/chat/completions",
        headers={
            "Authorization": "Bearer %s" % Config.AI_API_KEY,
            "Content-Type": "application/json",
        },
        json={
            "model": Config.AI_MODEL,
            "messages": messages,
            "max_tokens": 500,
            "temperature": 0.7,
        },
        timeout=Config.AI_TIMEOUT,
    )
    resp.raise_for_status()
    data = resp.json()
    reply = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
    reply = reply.strip()
    if not reply:
        return ""
    # 强制精简：超出上限直接截断
    if len(reply) > Config.AI_MAX_REPLY_LEN:
        reply = reply[: Config.AI_MAX_REPLY_LEN]
    return reply


def _publish_bot_message(content):
    """以「AI助手」身份把消息写入热窗口并推入归档队列（与用户消息同一套归档链路）。"""
    payload = {
        "msg_uuid": uuid.uuid4().hex,
        "nickname": BOT_NAME,
        "content": content,
        "created_at": _now_str(),
    }
    archive_task = {"type": "message", "payload": payload}

    pipe = get_redis().pipeline()
    pipe.lpush(HOT_KEY, json.dumps(payload, ensure_ascii=False))
    pipe.ltrim(HOT_KEY, 0, Config.HOT_MSGS_MAX - 1)
    pipe.rpush(Config.ARCHIVE_QUEUE_KEY, json.dumps(archive_task, ensure_ascii=False))
    pipe.execute()

    # 确保归档 Worker 已启动，消息随后被幂等写入 MySQL
    archive_worker.start_worker()
    logger.info("AI 助手已回复（%d 字）", len(content))
    return payload
