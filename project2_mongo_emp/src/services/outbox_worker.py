"""Outbox 同步 Worker：把 MySQL 事务内产生的事件异步投影到 MongoDB 派生库。

职责：
1. 轮询 outbox_events 中 status = PENDING 的事件，按 event_id 升序（同一 emp_no 内严格有序）消费；
2. 幂等投影：以 emp_no 为条件 update_one(..., upsert=True) 覆盖更新 emp_wide；
   过滤条件带 proj_version < version，保证重复投递不会回退到旧版本；
3. 聚合更新 dept_stats（从权威库聚合后覆盖写入，保证统计口径一致）；
4. 写入 op_logs（created_at 上有 TTL 索引，自动过期）；
5. 失败重试：retry_count 累加，超过上限置为 FAILED 并输出 ERROR 告警日志。

启动方式：
    独立进程（推荐）：python src/services/outbox_worker.py
    单次消费（测试）：python src/services/outbox_worker.py --once
    内嵌线程：把 .env 中 WORKER_EMBEDDED=1，由 app.py 自动拉起
"""

import argparse
import json
import logging
import os
import sys
import threading
import time
from datetime import datetime, timezone

# 保证以 `python src/services/outbox_worker.py` 启动时能导入 src 下的模块
SRC_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

import db  # noqa: E402
from config import Config  # noqa: E402
from pymongo.errors import DuplicateKeyError  # noqa: E402

logger = logging.getLogger("outbox_worker")

EMP_WIDE = "emp_wide"
DEPT_STATS = "dept_stats"
OP_LOGS = "op_logs"

_FETCH_SQL = """
SELECT event_id, aggregate_id, event_type, payload, retry_count, created_at
FROM outbox_events
WHERE status = %s
ORDER BY event_id ASC
LIMIT %s
"""


def _utcnow():
    """当前 UTC 时间（pymongo 会自动转换为 BSON Date）。"""
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# 事件拉取
# ---------------------------------------------------------------------------
def fetch_pending(limit):
    """拉取一批 PENDING 事件（按 event_id 升序）。"""
    rows = db.query_all(_FETCH_SQL, (Config.OUTBOX_PENDING, int(limit)))
    events = []
    for row in rows:
        try:
            payload = row["payload"]
            if isinstance(payload, (str, bytes)):
                payload = json.loads(payload)
            if not isinstance(payload, dict):
                raise ValueError("payload 不是 JSON 对象")
        except Exception as exc:
            logger.error("事件 %s payload 解析失败: %s", row["event_id"], exc)
            _mark_failed(row["event_id"], "payload 非法: %s" % exc)
            continue
        events.append(
            {
                "event_id": int(row["event_id"]),
                "emp_no": int(row["aggregate_id"]),
                "event_type": row["event_type"],
                "payload": payload,
                "retry_count": int(row["retry_count"]),
                "created_at": row["created_at"],
            }
        )
    return events


def _group_by_emp(events):
    """按 emp_no 分组并保持 event_id 顺序。

    同一员工的事件必须按产生顺序消费；组内只投影最新快照（幂等覆盖），
    但每条事件都要写 op_logs，保证操作轨迹完整。
    """
    groups = {}
    order = []
    for evt in events:
        emp_no = evt["emp_no"]
        if emp_no not in groups:
            groups[emp_no] = []
            order.append(emp_no)
        groups[emp_no].append(evt)
    return [(emp_no, groups[emp_no]) for emp_no in order]


# ---------------------------------------------------------------------------
# 幂等投影
# ---------------------------------------------------------------------------
def _project_emp_wide(payload):
    """幂等覆盖更新 emp_wide。

    过滤条件 {"emp_no": X, "proj_version": {"$lt": version}}：
      - 已存在且版本更高 → 不匹配，upsert 触发唯一索引冲突（DuplicateKeyError），忽略即可；
      - 不存在或版本更旧 → 覆盖写入最新快照。
    """
    emp_no = int(payload["emp_no"])
    version = int(payload.get("version") or 1)
    doc = {
        "emp_no": emp_no,
        "name": payload.get("name", ""),
        "dept_id": int(payload.get("dept_id") or 0),
        "dept_name": payload.get("dept_name", ""),
        "salary": float(payload.get("salary") or 0),
        "hire_date": payload.get("hire_date"),
        "status": payload.get("status", Config.STATUS_ACTIVE),
        "skills": payload.get("skills") or [],
        "projects": payload.get("projects") or [],
        "certificates": payload.get("certificates") or [],
        "version": version,
        "proj_version": version,
        "updated_at": _utcnow(),
    }
    try:
        db.get_collection(EMP_WIDE).update_one(
            {"emp_no": emp_no, "proj_version": {"$lt": version}},
            {"$set": doc},
            upsert=True,
        )
    except DuplicateKeyError:
        # 已有更高（或相同）版本的投影，属重复投递，忽略
        logger.debug("emp_no=%s 已存在更高版本投影，跳过 version=%s", emp_no, version)
    return doc


def _write_op_log(evt):
    """写入一条操作日志（event_id 唯一索引保证重复投递不产生重复日志）。"""
    payload = evt["payload"]
    doc = {
        "event_id": evt["event_id"],
        "action": evt["event_type"],
        "emp_no": evt["emp_no"],
        "before_val": payload.get("before"),
        "after_val": payload.get("after"),
        "operator": payload.get("operator", "system"),
        "created_at": _utcnow(),
    }
    try:
        db.get_collection(OP_LOGS).insert_one(doc)
    except DuplicateKeyError:
        logger.debug("op_logs 已存在 event_id=%s，跳过", evt["event_id"])


def _recompute_dept_stats(dept_names):
    """从权威库聚合后覆盖写入 dept_stats。

    只重算本批受影响的部门（含调岗前的原部门），避免全表重算。
    """
    if not dept_names:
        return
    names = sorted(set(n for n in dept_names if n))
    if not names:
        return

    placeholders = ",".join(["%s"] * len(names))
    rows = db.query_all(
        """
        SELECT d.dept_name,
               COUNT(e.emp_no) AS emp_count,
               COALESCE(AVG(e.salary), 0) AS avg_salary,
               COALESCE(MAX(e.salary), 0) AS max_salary,
               COALESCE(MIN(e.salary), 0) AS min_salary
        FROM departments d
        LEFT JOIN employees e
               ON e.dept_id = d.dept_id
              AND (%s = 0 OR e.status = %s)
        WHERE d.dept_name IN ({})
        GROUP BY d.dept_id, d.dept_name
        """.format(placeholders),
        (
            1 if Config.STATS_ONLY_ACTIVE else 0,
            Config.STATUS_ACTIVE,
            *names,
        ),
    )

    coll = db.get_collection(DEPT_STATS)
    now = _utcnow()
    for row in rows:
        coll.update_one(
            {"dept_name": row["dept_name"]},
            {
                "$set": {
                    "dept_name": row["dept_name"],
                    "emp_count": int(row["emp_count"] or 0),
                    "avg_salary": round(float(row["avg_salary"] or 0), 2),
                    "max_salary": round(float(row["max_salary"] or 0), 2),
                    "min_salary": round(float(row["min_salary"] or 0), 2),
                    "updated_at": now,
                }
            },
            upsert=True,
        )


# ---------------------------------------------------------------------------
# 状态回写
# ---------------------------------------------------------------------------
def _mark_done(event_ids):
    """把事件标记为 DONE（仅当仍为 PENDING 时更新，天然幂等）。"""
    if not event_ids:
        return
    placeholders = ",".join(["%s"] * len(event_ids))
    db.execute(
        "UPDATE outbox_events SET status = %s WHERE event_id IN ({}) AND status = %s".format(
            placeholders
        ),
        (Config.OUTBOX_DONE, *event_ids, Config.OUTBOX_PENDING),
    )


def _mark_retry(event_id, retry_count, reason):
    """失败重试：累加 retry_count，超过上限则置为 FAILED 并告警。"""
    next_retry = retry_count + 1
    if next_retry >= Config.WORKER_MAX_RETRY:
        _mark_failed(event_id, reason)
        return
    db.execute(
        "UPDATE outbox_events SET retry_count = %s WHERE event_id = %s AND status = %s",
        (next_retry, event_id, Config.OUTBOX_PENDING),
    )
    logger.warning(
        "事件 %s 投影失败（第 %s 次），将重试：%s", event_id, next_retry, reason
    )


def _mark_failed(event_id, reason):
    """超过重试上限：置为 FAILED 并输出 ERROR 告警日志。"""
    db.execute(
        "UPDATE outbox_events SET status = %s, retry_count = retry_count + 1 "
        "WHERE event_id = %s",
        (Config.OUTBOX_FAILED, event_id),
    )
    logger.error(
        "【告警】事件 %s 重试超过上限 %s，已置为 FAILED：%s",
        event_id,
        Config.WORKER_MAX_RETRY,
        reason,
    )


# ---------------------------------------------------------------------------
# 批处理主流程
# ---------------------------------------------------------------------------
def process_batch(limit=None):
    """处理一批事件，返回本批统计信息。

    流程：拉取 PENDING → 按 emp_no 分组 → 幂等投影 emp_wide + 写 op_logs
         → 汇总受影响部门重算 dept_stats → 统一标记 DONE。
    """
    limit = limit or Config.WORKER_BATCH_SIZE
    started = time.perf_counter()
    events = fetch_pending(limit)
    if not events:
        return {"fetched": 0, "done": 0, "failed": 0, "latencies": []}

    done_ids = []
    done_events = []
    failed = 0
    latencies = []
    affected_depts = set()

    for emp_no, group in _group_by_emp(events):
        latest = group[-1]  # 组内最后一条即最新快照
        try:
            payload = latest["payload"]
            _project_emp_wide(payload)

            # 记录调岗前后部门，用于重算 dept_stats
            affected_depts.add(payload.get("dept_name"))
            before = payload.get("before") or {}
            if isinstance(before, dict):
                affected_depts.add(before.get("dept_name"))

            # 每条事件都写操作日志（保持顺序）
            for evt in group:
                _write_op_log(evt)

            done_ids.extend(evt["event_id"] for evt in group)
            done_events.extend(group)
        except Exception as exc:  # 单个员工组失败不影响其它员工
            failed += len(group)
            reason = "%s: %s" % (type(exc).__name__, exc)
            for evt in group:
                try:
                    _mark_retry(evt["event_id"], evt["retry_count"], reason)
                except Exception as inner:
                    logger.error("回写事件状态失败 event_id=%s: %s", evt["event_id"], inner)

    # 部门统计统一重算一次，失败则整批事件进入重试（避免统计口径不一致）
    try:
        _recompute_dept_stats(affected_depts)
    except Exception as exc:
        reason = "dept_stats 重算失败 %s: %s" % (type(exc).__name__, exc)
        logger.error(reason)
        failed += len(done_events)
        for evt in done_events:
            try:
                _mark_retry(evt["event_id"], evt["retry_count"], reason)
            except Exception as inner:
                logger.error("回写事件状态失败 event_id=%s: %s", evt["event_id"], inner)
        done_ids = []
        done_events = []

    # 统一标记 DONE（仅 PENDING 会被更新，重复消费天然幂等）
    _mark_done(done_ids)

    # 记录“事件产生 → 投影完成”时延
    for evt in done_events:
        created = evt.get("created_at")
        if isinstance(created, datetime):
            now = datetime.now(created.tzinfo) if created.tzinfo else datetime.now()
            latencies.append(max(0.0, (now - created).total_seconds()))

    cost = time.perf_counter() - started
    if latencies:
        ordered = sorted(latencies)
        p50 = ordered[int((len(ordered) - 1) * 0.50)]
        p95 = ordered[int((len(ordered) - 1) * 0.95)]
        logger.info(
            "本批事件 %s 条，成功 %s，失败 %s，耗时 %.3fs，投影时延 P50=%.3fs P95=%.3fs",
            len(events),
            len(done_ids),
            failed,
            cost,
            p50,
            p95,
        )
    else:
        logger.info(
            "本批事件 %s 条，成功 %s，失败 %s，耗时 %.3fs",
            len(events),
            len(done_ids),
            failed,
            cost,
        )

    return {
        "fetched": len(events),
        "done": len(done_ids),
        "failed": failed,
        "latencies": latencies,
    }


# ---------------------------------------------------------------------------
# 运行入口
# ---------------------------------------------------------------------------
class OutboxWorker(threading.Thread):
    """内嵌线程模式的 Worker（仅当 WORKER_EMBEDDED=1 时使用）。"""

    def __init__(self, poll_interval=None, batch_size=None):
        super().__init__(name="outbox-worker", daemon=True)
        self.poll_interval = poll_interval or Config.WORKER_POLL_INTERVAL
        self.batch_size = batch_size or Config.WORKER_BATCH_SIZE
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        logger.info("内嵌 Outbox Worker 已启动")
        while not self._stop_event.is_set():
            try:
                result = process_batch(self.batch_size)
                if result["fetched"] == 0:
                    self._stop_event.wait(self.poll_interval)
            except Exception as exc:
                logger.error("Worker 循环异常: %s", exc)
                self._stop_event.wait(1.0)
        logger.info("内嵌 Outbox Worker 已停止")


def start_worker():
    """启动内嵌 Worker 线程（若配置开启）。"""
    if not Config.WORKER_EMBEDDED:
        return None
    worker = OutboxWorker()
    worker.start()
    return worker


def run_forever(poll_interval=None, batch_size=None):
    """独立进程模式：持续轮询 Outbox，直到收到停止信号。"""
    poll_interval = poll_interval or Config.WORKER_POLL_INTERVAL
    batch_size = batch_size or Config.WORKER_BATCH_SIZE
    logger.info(
        "Outbox Worker 启动：MySQL=%s/%s → MongoDB=%s，轮询间隔 %.2fs，批大小 %s，重试上限 %s",
        Config.MYSQL_HOST,
        Config.MYSQL_DB,
        Config.MONGO_DB,
        poll_interval,
        batch_size,
        Config.WORKER_MAX_RETRY,
    )

    idle_rounds = 0
    while True:
        try:
            result = process_batch(batch_size)
            if result["fetched"] == 0:
                idle_rounds += 1
                time.sleep(poll_interval)
            else:
                idle_rounds = 0
        except KeyboardInterrupt:
            logger.info("收到中断信号，Worker 退出")
            break
        except Exception as exc:
            logger.error("Worker 循环异常（1 秒后重试）: %s", exc)
            time.sleep(1.0)


def main():
    """命令行入口。"""
    parser = argparse.ArgumentParser(description="Outbox 同步 Worker（MySQL → MongoDB）")
    parser.add_argument("--once", action="store_true", help="只消费一次当前积压事件后退出")
    parser.add_argument("--batch-size", type=int, default=None, help="单批最大事件数")
    parser.add_argument("--poll-interval", type=float, default=None, help="轮询间隔（秒）")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    if args.once:
        # 循环消费直到没有 PENDING 事件为止（便于测试脚本追平积压）
        total = 0
        while True:
            result = process_batch(args.batch_size)
            total += result["done"]
            if result["fetched"] == 0:
                break
        logger.info("单次消费完成，累计处理 %s 条事件", total)
        return

    run_forever(args.poll_interval, args.batch_size)


if __name__ == "__main__":
    main()
