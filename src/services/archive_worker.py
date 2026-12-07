"""异步归档 Worker：基于 Redis List 的安全队列，把 Redis 侧写事件可靠落到 MySQL。

设计目的（对应架构红线“禁止请求内跨库直接双写”）：
1. HTTP 请求线程只写 Redis（实时层），立即返回；
2. 归档任务以 JSON 字符串 RPUSH 进 chat:archive_queue（Redis List，进程外可见）；
3. Worker 用 RPOPLPUSH 把任务从 archive_queue 原子移动到 archive_processing
   （“取出即登记”），批量 INSERT IGNORE 写入 MySQL，成功后用 LREM 从 processing 移除；
4. 进程被杀或 MySQL 宕机时，任务仍留在 archive_processing 中；
   Worker 启动时先把 processing 残留任务全部搬回 archive_queue，实现零丢失自动追平；
5. 消息使用 INSERT IGNORE + msg_uuid 唯一键保证幂等，重复消费不会产生脏数据；
6. 由于 RPUSH 入队 + RPOPLPUSH 出队是 LIFO 顺序，Worker 每轮把队列抽干后
   按 created_at 升序排序再批量入库，补偿顺序，保证 MySQL 自增 id 与消息时间顺序一致。
"""

import json
import logging
import threading
import time

from config import Config
from db import MySQLUnavailable, execute, execute_many, get_redis

logger = logging.getLogger(__name__)

QUEUE_KEY = Config.ARCHIVE_QUEUE_KEY
PROCESSING_KEY = Config.ARCHIVE_PROCESSING_KEY

# 单次批量写 MySQL 的条数（减少提交次数）
BATCH_SIZE = 100
# 单轮最多从队列抽干的任务数（防止极端积压时一次性占用过多内存）
DRAIN_MAX = 2000
# 队列为空时的轮询间隔（秒）
POLL_INTERVAL = 0.2
# MySQL 故障时的重试退避上限（秒）；任务不丢弃，恢复后自动追平
RETRY_BACKOFF_MAX = 5.0

# 幂等归档：msg_uuid 唯一键冲突时静默忽略
MSG_INSERT_SQL = (
    "INSERT IGNORE INTO messages (msg_uuid, nickname, content, created_at) "
    "VALUES (%s, %s, %s, %s)"
)

ACCOUNT_UPSERT_SQL = (
    "INSERT INTO accounts (nickname, created_at, last_login_at, status) "
    "VALUES (%s, NOW(3), NOW(3), 1) "
    "ON DUPLICATE KEY UPDATE last_login_at = NOW(3)"
)

AUDIT_INSERT_SQL = (
    "INSERT INTO audit_logs (nickname, action, ip, created_at) "
    "VALUES (%s, %s, %s, NOW(3))"
)

_start_lock = threading.Lock()
_started = False


def enqueue(task_type, payload):
    """把一个归档任务 RPUSH 进 Redis 安全队列。

    task_type: message / account / audit
    队列在 Redis 中，进程崩溃不会丢任务；Worker 重启后自动追平。
    """
    start_worker()
    task = {"type": task_type, "payload": payload}
    try:
        get_redis().rpush(QUEUE_KEY, json.dumps(task, ensure_ascii=False))
    except Exception:
        # 入队失败必须让调用方感知，否则消息会只留在热窗口而永久丢失归档
        logger.exception("归档任务入队失败: %s", task_type)
        raise


def start_worker():
    """启动后台 Worker 线程（幂等，多次调用只会启动一个线程）。"""
    global _started
    with _start_lock:
        if _started:
            return
        thread = threading.Thread(target=_worker_loop, name="archive-worker", daemon=True)
        thread.start()
        _started = True
        logger.info("异步归档 Worker 已启动（队列 %s / 处理中 %s）", QUEUE_KEY, PROCESSING_KEY)


def _recover_processing():
    """启动自愈：把 archive_processing 中残留的未完成任务搬回 archive_queue。

    进程被 kill 或 MySQL 宕机期间，任务会停留在 processing 列表中；
    这里在 Worker 启动时全部搬回主队列，保证零丢失。
    """
    r = get_redis()
    moved = 0
    while True:
        raw = r.rpoplpush(PROCESSING_KEY, QUEUE_KEY)
        if raw is None:
            break
        moved += 1
    if moved:
        logger.warning("发现 %d 条未完成归档任务，已重新放回 %s 等待追平", moved, QUEUE_KEY)
    return moved


def _drain():
    """用 RPOPLPUSH 把队列中的任务原子移动到 processing，返回原始 JSON 列表。"""
    r = get_redis()
    raws = []
    while len(raws) < DRAIN_MAX:
        raw = r.rpoplpush(QUEUE_KEY, PROCESSING_KEY)
        if raw is None:
            break
        raws.append(raw)
    return raws


def _ack(raws):
    """归档成功后把任务从 processing 中移除（确认消费）。"""
    if not raws:
        return
    pipe = get_redis().pipeline()
    for raw in raws:
        pipe.lrem(PROCESSING_KEY, 1, raw)
    pipe.execute()


def _worker_loop():
    """Worker 主循环：优先重试上一轮失败批次，否则抽干队列并批量归档。"""
    _recover_processing()

    retry_raws = []  # 上一轮写 MySQL 失败、仍留在 processing 中的任务
    backoff = 0.5

    while True:
        try:
            raws = retry_raws if retry_raws else _drain()
            if not raws:
                time.sleep(POLL_INTERVAL)
                continue

            if _process_batch(raws):
                _ack(raws)
                retry_raws = []
                backoff = 0.5
            else:
                # 任务保留在 processing 中，进程若在此期间退出，下次启动会自动搬回队列
                retry_raws = raws
                logger.warning(
                    "归档失败，%d 条任务保留在 %s，%.1f 秒后重试",
                    len(raws),
                    PROCESSING_KEY,
                    backoff,
                )
                time.sleep(backoff)
                backoff = min(RETRY_BACKOFF_MAX, backoff * 2)
        except Exception:
            logger.exception("归档 Worker 循环异常")
            time.sleep(1.0)


def _is_valid_message(payload):
    """校验消息任务字段完整性，缺字段的任务直接丢弃，避免写入空行脏数据。"""
    if not isinstance(payload, dict):
        return False
    required = ("msg_uuid", "nickname", "content", "created_at")
    missing = [field for field in required if not payload.get(field)]
    if missing:
        logger.error("归档消息缺少字段 %s，已丢弃: %r", missing, payload)
        return False
    return True


def _process_batch(raws):
    """处理一批任务：消息按时间升序批量 INSERT IGNORE，其余逐条处理。

    返回 True 表示全部成功，可以从 processing 中移除；False 表示需要重试。
    """
    tasks = []
    for raw in raws:
        try:
            task = json.loads(raw)
        except (TypeError, ValueError):
            logger.error("归档任务格式非法，已丢弃: %r", raw[:200])
            continue
        if isinstance(task, dict) and task.get("type"):
            tasks.append(task)
        else:
            logger.error("归档任务缺少 type 字段，已丢弃: %r", raw[:200])

    message_tasks = [
        t
        for t in tasks
        if t.get("type") == "message" and _is_valid_message(t.get("payload"))
    ]

    if message_tasks:
        # LIFO 出队导致顺序反转，这里按 created_at 升序排序补偿，
        # 保证 MySQL 自增 id 与消息发送时间顺序一致（id 游标分页依赖此顺序）。
        payloads = sorted(
            (t["payload"] for t in message_tasks),
            key=lambda p: str(p.get("created_at") or ""),
        )
        rows = [
            (
                p.get("msg_uuid"),
                p.get("nickname"),
                p.get("content"),
                p.get("created_at"),
            )
            for p in payloads
        ]
        for start in range(0, len(rows), BATCH_SIZE):
            chunk = rows[start : start + BATCH_SIZE]
            try:
                execute_many(MSG_INSERT_SQL, chunk)
            except MySQLUnavailable:
                logger.warning("MySQL 不可用，消息归档暂停")
                return False
            except Exception:
                logger.exception("消息批量归档失败")
                return False

    for task in tasks:
        if task.get("type") == "message":
            continue
        if not _process_single(task):
            return False

    return True


def _process_single(task):
    """处理账号 / 审计等单条任务，返回是否成功。"""
    try:
        payload = task.get("payload") or {}
        if task["type"] == "account":
            execute(ACCOUNT_UPSERT_SQL, (payload.get("nickname"),))
        elif task["type"] == "audit":
            execute(
                AUDIT_INSERT_SQL,
                (payload.get("nickname"), payload.get("action"), payload.get("ip")),
            )
        else:
            logger.warning("未知归档任务类型: %s", task.get("type"))
        return True
    except MySQLUnavailable:
        logger.warning("MySQL 不可用，%s 归档暂停", task.get("type"))
        return False
    except Exception:
        logger.exception("归档任务执行失败: %s", task)
        return False
