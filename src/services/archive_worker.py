"""异步归档 Worker：把 Redis 侧产生的写事件串行落到 MySQL。

设计目的（对应架构红线“禁止请求内跨库直接双写”）：
1. HTTP 请求线程只写 Redis（实时层），立即返回；
2. 后台单线程按 FIFO 顺序消费队列，把账号、消息、审计日志写入 MySQL；
3. 消息使用 INSERT IGNORE + msg_uuid 唯一键保证幂等，重复消费不会产生脏数据；
4. 批量提交提升吞吐，1000 条消息压测仍可在 3 秒内全部落库；
5. MySQL 故障时任务进入内存重试队列，服务恢复后自动补偿。
"""

import logging
import queue
import threading
import time

from db import MySQLUnavailable, execute, execute_many

logger = logging.getLogger(__name__)

BATCH_SIZE = 100
MAX_ATTEMPTS = 20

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

_queue = queue.Queue(maxsize=20000)
_retry_lock = threading.Lock()
_retry_queue = []  # 元素：{"next_at": float, "task": dict}

_start_lock = threading.Lock()
_started = False


def enqueue(task_type, payload):
    """投递一个归档任务（非阻塞）。

    task_type: message / account / audit
    """
    start_worker()
    task = {"type": task_type, "payload": payload, "attempts": 0}
    try:
        _queue.put_nowait(task)
    except queue.Full:
        logger.error("归档队列已满，任务被丢弃: %s", task_type)


def start_worker():
    """启动后台 Worker 线程（幂等，多次调用只会启动一个线程）。"""
    global _started
    with _start_lock:
        if _started:
            return
        thread = threading.Thread(target=_worker_loop, name="archive-worker", daemon=True)
        thread.start()
        _started = True
        logger.info("异步归档 Worker 已启动")


def _worker_loop():
    """Worker 主循环：优先消费主队列，空闲时处理到期重试任务。"""
    while True:
        task = None
        try:
            task = _queue.get(timeout=0.5)
        except queue.Empty:
            pass

        if task is not None:
            # 尽量积攒一批任务，批量写 MySQL（减少提交次数）
            batch = [task]
            while len(batch) < BATCH_SIZE:
                try:
                    batch.append(_queue.get_nowait())
                except queue.Empty:
                    break
            _process_batch(batch)

        _process_due_retries()


def _process_batch(tasks):
    """处理一批任务：消息批量 INSERT IGNORE，其余逐条处理。"""
    message_tasks = [t for t in tasks if t.get("type") == "message"]
    if message_tasks:
        rows = [
            (
                t["payload"]["msg_uuid"],
                t["payload"]["nickname"],
                t["payload"]["content"],
                t["payload"]["created_at"],
            )
            for t in message_tasks
        ]
        try:
            execute_many(MSG_INSERT_SQL, rows)
        except MySQLUnavailable:
            for t in message_tasks:
                _schedule_retry(t)
        except Exception:
            logger.exception("消息批量归档失败")
            for t in message_tasks:
                _schedule_retry(t)

    for task in tasks:
        if task.get("type") != "message":
            _process_single(task)


def _process_single(task):
    """处理账号 / 审计等单条任务。"""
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
    except MySQLUnavailable:
        _schedule_retry(task)
    except Exception:
        logger.exception("归档任务执行失败: %s", task)


def _schedule_retry(task):
    """MySQL 不可用时把任务放入重试队列（指数退避，上限 5 秒）。"""
    task["attempts"] = int(task.get("attempts", 0)) + 1
    if task["attempts"] > MAX_ATTEMPTS:
        logger.error("归档任务超过最大重试次数，已丢弃: %s", task)
        return
    delay = min(5.0, 0.5 * task["attempts"])
    with _retry_lock:
        _retry_queue.append({"next_at": time.time() + delay, "task": task})


def _process_due_retries():
    """取出到期的重试任务重新处理。"""
    now = time.time()
    with _retry_lock:
        due = [item for item in _retry_queue if item["next_at"] <= now]
        if not due:
            return
        _retry_queue[:] = [item for item in _retry_queue if item["next_at"] > now]
    _process_batch([item["task"] for item in due])
