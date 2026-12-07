"""消息服务：热窗口缓存、限流、历史分页与冷热分层回填。

数据流（Cache-Aside + 热冷分层）：
- 写：先 LPUSH 到 Redis 热窗口并 LTRIM 0 199，再投递异步归档任务写 MySQL；
- 读：优先读 Redis 热窗口；热窗口为空时，回源 MySQL 取“最近 200 条”回填
  （严禁全量灌入），之后仍只返回前 20 条；
- 历史翻页：直接查询 MySQL，按 created_at 做 keyset 分页，每页 20 条。
"""

import hashlib
import json
import logging
import time
import uuid
from datetime import datetime

from config import Config
from db import MySQLUnavailable, get_redis, query_all
from services import archive_worker

logger = logging.getLogger(__name__)

HOT_KEY = Config.HOT_MSGS_KEY
BACKFILL_LOCK = "chat:lock:backfill"
BACKFILL_LIMIT = Config.HOT_MSGS_MAX  # 最多回填 200 条（热窗口容量）


def _now_str():
    """当前时间字符串（毫秒精度，与 MySQL DATETIME(3) 对齐）。"""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _safe_load(raw):
    """安全地把 Redis 中的 JSON 字符串还原为字典。"""
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _row_to_payload(row):
    """把 MySQL 行转换为与 Redis 热窗口一致的 JSON 结构。"""
    created = row.get("created_at")
    if isinstance(created, datetime):
        created = created.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    elif created is not None:
        created = str(created)
    return {
        "msg_uuid": row.get("msg_uuid"),
        "nickname": row.get("nickname"),
        "content": row.get("content"),
        "created_at": created,
    }


def _read_hot(limit):
    """只读 Redis 热窗口，返回“新 -> 旧”的列表。"""
    raw = get_redis().lrange(HOT_KEY, 0, max(0, limit - 1))
    messages = []
    for item in raw:
        payload = _safe_load(item)
        if payload:
            messages.append(payload)
    return messages


def _backfill_hot_window():
    """热窗口为空时从 MySQL 回填最近 200 条，返回“新 -> 旧”列表。

    使用 Redis 分布式锁避免并发请求同时回填导致重复数据。
    """
    r = get_redis()
    if not r.set(BACKFILL_LOCK, "1", nx=True, ex=10):
        # 已有请求在回填，稍等后直接读热窗口即可
        time.sleep(0.1)
        return _read_hot(Config.RECENT_LIMIT)

    try:
        if r.llen(HOT_KEY) > 0:
            return _read_hot(Config.RECENT_LIMIT)

        try:
            rows = query_all(
                "SELECT msg_uuid, nickname, content, created_at "
                "FROM messages ORDER BY created_at DESC, id DESC LIMIT %s",
                (BACKFILL_LIMIT,),
            )
        except MySQLUnavailable:
            # 持久层降级：保持热窗口为空，实时聊天仍可继续
            return []

        if not rows:
            return []

        payloads = [_row_to_payload(row) for row in rows]  # 新 -> 旧

        # 由旧到新依次 LPUSH，最终最新的消息位于表头（index 0）
        pipe = r.pipeline()
        for payload in reversed(payloads):
            pipe.lpush(HOT_KEY, json.dumps(payload, ensure_ascii=False))
        pipe.execute()

        logger.info("已从 MySQL 回填 %d 条消息到 Redis 热窗口", len(payloads))
        return payloads
    finally:
        r.delete(BACKFILL_LOCK)


def get_recent_messages(limit=Config.RECENT_LIMIT):
    """获取最近消息（默认 20 条），热窗口为空时自动回源 MySQL 回填。"""
    messages = _read_hot(limit)
    if messages:
        return messages
    return _backfill_hot_window()[:limit]


def send_message(nickname, content):
    """发送消息：校验 -> 限流 -> 写热窗口并裁剪 -> 异步归档。

    返回 {"ok": True, "message": {...}} 或 {"ok": False, "error": "...", "ttl": n}
    """
    content = (content or "").strip()
    if not content:
        return {"ok": False, "error": "消息内容不能为空"}
    if len(content) > Config.CONTENT_MAX_LEN:
        return {"ok": False, "error": "单条消息不能超过 %d 字" % Config.CONTENT_MAX_LEN}

    r = get_redis()

    # 防刷屏：同一昵称 + 相同内容 120 秒内只允许发送一次。
    # SET NX EX 单条命令完成“判断 + 占位 + 过期”，避免先读后写。
    digest = hashlib.md5(content.encode("utf-8")).hexdigest()
    limit_key = "%s%s:%s" % (Config.LIMIT_KEY_PREFIX, nickname, digest)
    if not r.set(limit_key, "1", nx=True, ex=Config.RATE_LIMIT_SECONDS):
        ttl = r.ttl(limit_key)
        if not isinstance(ttl, int) or ttl < 0:
            ttl = Config.RATE_LIMIT_SECONDS
        return {
            "ok": False,
            "error": "相同内容发送过于频繁，请 %d 秒后再试" % ttl,
            "ttl": ttl,
        }

    payload = {
        "msg_uuid": uuid.uuid4().hex,
        "nickname": nickname,
        "content": content,
        "created_at": _now_str(),
    }

    # 先写 Redis 热窗口并裁剪，保证实时性
    pipe = r.pipeline()
    pipe.lpush(HOT_KEY, json.dumps(payload, ensure_ascii=False))
    pipe.ltrim(HOT_KEY, 0, Config.HOT_MSGS_MAX - 1)
    pipe.execute()

    # 再通过后台队列幂等归档到 MySQL（请求内不做跨库直接双写）
    archive_worker.enqueue("message", payload)

    return {"ok": True, "message": payload}


def _normalize_before(before):
    """校验翻页游标时间，非法格式回退为当前时间。"""
    if not before:
        return _now_str()
    text = str(before).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        except ValueError:
            continue
    return _now_str()


def get_history(before=None, page_size=Config.HISTORY_PAGE_SIZE):
    """向上翻页：直接查询 MySQL，返回早于 before 的 20 条消息。

    返回 {"ok": True, "messages": [...], "has_more": bool}
      或 {"ok": False, "degraded": True, "error": "..."}
    """
    cursor = _normalize_before(before)
    try:
        # 多取 1 条用于判断是否还有更早的数据
        rows = query_all(
            "SELECT msg_uuid, nickname, content, created_at "
            "FROM messages WHERE created_at < %s "
            "ORDER BY created_at DESC, id DESC LIMIT %s",
            (cursor, page_size + 1),
        )
    except MySQLUnavailable:
        logger.warning("MySQL 不可用，历史消息查询降级")
        return {"ok": False, "degraded": True, "error": "持久层降级，历史消息暂不可查"}

    has_more = len(rows) > page_size
    rows = rows[:page_size]
    return {
        "ok": True,
        "messages": [_row_to_payload(row) for row in rows],
        "has_more": has_more,
    }
