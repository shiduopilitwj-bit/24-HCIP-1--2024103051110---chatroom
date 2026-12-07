"""自动化压测与对账脚本。

验收项：
    A) 10 线程并发新增员工：验证生成 10 个不同工号且无异常；
    B) 批量生成 1 万条测试数据：验证列表查询走索引且 P95 < 200ms；
    C) 记录“事件产生 → 投影完成”延迟：要求 P95 < 1s；
    D) 模拟 Worker 停机后重启，验证积压事件被追平。

用法：
    # 推荐：先停掉手动启动的独立 Worker，由脚本自行管理 Worker 生命周期
    python tests/bench_emp.py

    # 不由脚本管理 Worker（需自行保证 Worker 正在运行），跳过停机/重启项
    python tests/bench_emp.py --no-manage-worker

    # 调整规模
    python tests/bench_emp.py --bulk 10000 --sample 300 --threads 10
"""

import argparse
import json
import os
import random
import subprocess
import sys
import threading
import time
from datetime import date, datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_DIR = os.path.join(BASE_DIR, "src")
for path in (BASE_DIR, SRC_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

import pymysql  # noqa: E402
from dotenv import load_dotenv  # noqa: E402
from pymongo import MongoClient  # noqa: E402

load_dotenv(os.path.join(BASE_DIR, ".env"))

import db  # noqa: E402
from config import Config  # noqa: E402
from services import employee_service, query_service  # noqa: E402

# 压测数据统一前缀，便于识别与清理
NAME_PREFIX = "压测"

# 验收阈值
LIST_P95_LIMIT_MS = 200.0
PROJ_P95_LIMIT_S = 1.0


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------
def _env_int(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def mysql_connect():
    """直连 MySQL（用于批量造数与状态观察）。"""
    return pymysql.connect(
        host=Config.MYSQL_HOST,
        port=Config.MYSQL_PORT,
        user=Config.MYSQL_USER,
        password=Config.MYSQL_PASSWORD,
        database=Config.MYSQL_DB,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=5,
    )


def mongo_connect():
    """直连 MongoDB（用于投影观察与 explain）。"""
    client = MongoClient(Config.MONGO_URI, serverSelectionTimeoutMS=5000)
    return client[Config.MONGO_DB]


def percentile(values, pct):
    """计算百分位（最近秩法）。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = int(round((len(ordered) - 1) * pct))
    return ordered[max(0, min(index, len(ordered) - 1))]


def random_hire_date():
    """随机入职日期（2015-01-01 ~ 2025-12-31）。"""
    start = date(2015, 1, 1).toordinal()
    end = date(2025, 12, 31).toordinal()
    return date.fromordinal(random.randint(start, end))


def pending_count(conn):
    """Outbox 中 PENDING 事件数量。"""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING'")
        return int(cur.fetchone()["cnt"])


def wait_drained(conn, timeout, label="Outbox"):
    """等待 PENDING 事件清零，返回 (是否追平, 耗时秒)。"""
    start = time.perf_counter()
    deadline = start + timeout
    while True:
        left = pending_count(conn)
        if left == 0:
            return True, time.perf_counter() - start
        if time.perf_counter() >= deadline:
            print("  [超时] %s 仍有 %s 条 PENDING 事件" % (label, left))
            return False, time.perf_counter() - start
        time.sleep(0.1)


class WorkerProcess:
    """管理独立 Worker 子进程（停机 / 重启模拟）。"""

    def __init__(self):
        self.proc = None

    def start(self):
        if self.proc and self.proc.poll() is None:
            return
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(SRC_DIR, "services", "outbox_worker.py")],
            cwd=BASE_DIR,
        )
        time.sleep(0.8)  # 等待 Worker 完成初始化

    def stop(self):
        if not self.proc:
            return
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.proc = None

    @property
    def running(self):
        return bool(self.proc and self.proc.poll() is None)


# ---------------------------------------------------------------------------
# A) 10 线程并发新增
# ---------------------------------------------------------------------------
def test_concurrent_create(threads=10):
    """10 线程并发新增员工，验证生成 10 个不同工号且无异常。"""
    print("\n==== A) %s 线程并发新增员工 ====" % threads)
    departments = employee_service.list_departments()
    dept_ids = [int(d["dept_id"]) for d in departments]
    barrier = threading.Barrier(threads)
    lock = threading.Lock()
    results = []
    errors = []

    def worker(idx):
        barrier.wait()  # 所有线程同一时刻发起
        try:
            res = employee_service.create_employee(
                {
                    "name": "%s并发%02d" % (NAME_PREFIX, idx),
                    "dept_id": random.choice(dept_ids),
                    "salary": round(random.uniform(8000, 30000), 2),
                    "hire_date": random_hire_date().strftime("%Y-%m-%d"),
                    "skills": ["Python", "MongoDB"],
                },
                operator="bench",
            )
            with lock:
                results.append(res)
        except Exception as exc:  # 记录异常，不能吞掉
            with lock:
                errors.append("%s: %s" % (type(exc).__name__, exc))

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    started = time.perf_counter()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    cost = time.perf_counter() - started

    emp_nos = sorted(r["emp_no"] for r in results)
    distinct = len(set(emp_nos))
    print("  成功 %s 条，异常 %s 条，耗时 %.3fs" % (len(results), len(errors), cost))
    print("  生成工号: %s" % emp_nos)
    if errors:
        for err in errors[:5]:
            print("  [异常] %s" % err)

    ok = len(errors) == 0 and len(results) == threads and distinct == threads
    print("  结果: %s（要求 %s 个不同工号且无异常）" % ("PASS" if ok else "FAIL", threads))
    return {"ok": ok, "emp_nos": emp_nos, "errors": errors}


# ---------------------------------------------------------------------------
# B) 批量造数 + 列表查询性能
# ---------------------------------------------------------------------------
def bulk_insert(conn, total, batch=1000):
    """批量写入测试员工与对应 Outbox 事件（同一事务）。"""
    print("\n==== B) 批量生成 %s 条测试数据 ====" % total)
    departments = employee_service.list_departments()
    dept_ids = [int(d["dept_id"]) for d in departments]

    with conn.cursor() as cur:
        cur.execute("SELECT COALESCE(MAX(emp_no), 0) AS max_no FROM employees")
        last_no = int(cur.fetchone()["max_no"])

    inserted = 0
    started = time.perf_counter()
    conn.autocommit(False)
    try:
        with conn.cursor() as cur:
            while inserted < total:
                size = min(batch, total - inserted)
                rows = []
                for i in range(size):
                    idx = inserted + i
                    rows.append(
                        (
                            "%s批量%06d" % (NAME_PREFIX, idx),
                            random.choice(dept_ids),
                            round(random.uniform(6000, 40000), 2),
                            random_hire_date(),
                            Config.STATUS_ACTIVE,
                            json.dumps(["Python", "MySQL"], ensure_ascii=False),
                            json.dumps(["压测项目"], ensure_ascii=False),
                            json.dumps([], ensure_ascii=False),
                        )
                    )
                cur.executemany(
                    """
                    INSERT INTO employees
                      (name, dept_id, salary, hire_date, status, skills, projects, certificates, version)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 1)
                    """,
                    rows,
                )
                inserted += size
                print("  已写入 %s / %s" % (inserted, total))

            # 为新增员工批量生成 Outbox 事件（与业务写入同一事务）
            cur.execute(
                """
                INSERT INTO outbox_events (aggregate_id, event_type, payload, status)
                SELECT e.emp_no, 'EMP_CREATED',
                       JSON_OBJECT(
                         'emp_no', e.emp_no,
                         'name', e.name,
                         'dept_id', e.dept_id,
                         'dept_name', d.dept_name,
                         'salary', e.salary,
                         'hire_date', DATE_FORMAT(e.hire_date, '%%Y-%%m-%%d'),
                         'status', e.status,
                         'skills', COALESCE(e.skills, JSON_ARRAY()),
                         'projects', COALESCE(e.projects, JSON_ARRAY()),
                         'certificates', COALESCE(e.certificates, JSON_ARRAY()),
                         'version', e.version,
                         'operator', 'bench',
                         'before', NULL,
                         'after', JSON_OBJECT(
                           'emp_no', e.emp_no,
                           'name', e.name,
                           'dept_id', e.dept_id,
                           'dept_name', d.dept_name,
                           'salary', e.salary,
                           'hire_date', DATE_FORMAT(e.hire_date, '%%Y-%%m-%%d'),
                           'status', e.status
                         )
                       ),
                       'PENDING'
                FROM employees e
                JOIN departments d ON d.dept_id = e.dept_id
                WHERE e.emp_no > %s
                """,
                (last_no,),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit(True)

    cost = time.perf_counter() - started
    print("  批量写入完成：%s 条，耗时 %.2fs（约 %.0f 条/秒）"
          % (total, cost, total / cost if cost else 0))
    return {"last_no": last_no, "cost": cost}


def _find_stage(plan, stage):
    """在 explain 结果中递归查找指定阶段。"""
    if isinstance(plan, dict):
        if plan.get("stage") == stage:
            return True
        return any(_find_stage(v, stage) for v in plan.values())
    if isinstance(plan, list):
        return any(_find_stage(v, stage) for v in plan)
    return False


def test_list_query_performance(mdb, rounds=200):
    """验证列表查询走索引且 P95 < 200ms。"""
    print("\n==== B2) 列表查询性能与索引检查 ====")
    dept_names = query_service.list_dept_names()
    coll = mdb["emp_wide"]

    cases = [
        {"name": "默认（在职 + 按工号排序分页）", "kwargs": {}},
        {"name": "按部门筛选", "kwargs": {"dept_name": dept_names[0] if dept_names else None}},
        {"name": "入职时间区间", "kwargs": {"hire_from": "2018-01-01", "hire_to": "2022-12-31"}},
        {"name": "部门 + 时间区间 + 第 5 页",
         "kwargs": {"dept_name": dept_names[0] if dept_names else None,
                    "hire_from": "2018-01-01", "hire_to": "2024-12-31", "page": 5}},
    ]

    all_latencies = []
    for case in cases:
        latencies = []
        for _ in range(rounds):
            started = time.perf_counter()
            query_service.list_employees(**case["kwargs"])
            latencies.append((time.perf_counter() - started) * 1000)
        all_latencies.extend(latencies)
        print("  %-28s P50=%.1fms P95=%.1fms" % (
            case["name"], percentile(latencies, 0.50), percentile(latencies, 0.95)))

    # 索引检查：对列表查询做 explain，确认走 IXSCAN 而非 COLLSCAN
    query = {"status": Config.STATUS_ACTIVE}
    if dept_names:
        query["dept_name"] = dept_names[0]
    plan = coll.find(query).sort("emp_no", 1).skip(0).limit(Config.PAGE_SIZE).explain()
    index_scan = _find_stage(plan, "IXSCAN")
    coll_scan = _find_stage(plan, "COLLSCAN")
    print("  explain: IXSCAN=%s COLLSCAN=%s" % (index_scan, coll_scan))

    p95 = percentile(all_latencies, 0.95)
    ok = p95 < LIST_P95_LIMIT_MS and index_scan and not coll_scan
    print("  总体 P95=%.1fms（要求 < %.0fms），索引: %s → %s"
          % (p95, LIST_P95_LIMIT_MS, "命中" if index_scan and not coll_scan else "未命中", "PASS" if ok else "FAIL"))
    return {"ok": ok, "p95_ms": p95, "index_scan": index_scan, "coll_scan": coll_scan}


# ---------------------------------------------------------------------------
# C) 事件产生 → 投影完成 延迟
# ---------------------------------------------------------------------------
def test_projection_latency(conn, mdb, sample=300):
    """记录事件产生到投影完成的 P50 / P95 延迟（要求 P95 < 1s）。"""
    print("\n==== C) 事件产生 → 投影完成延迟（样本 %s 条）====" % sample)
    departments = employee_service.list_departments()
    dept_ids = [int(d["dept_id"]) for d in departments]

    created = []  # (emp_no, event_id, created_at)
    for i in range(sample):
        res = employee_service.create_employee(
            {
                "name": "%s延迟%05d" % (NAME_PREFIX, i),
                "dept_id": random.choice(dept_ids),
                "salary": round(random.uniform(8000, 30000), 2),
                "hire_date": random_hire_date().strftime("%Y-%m-%d"),
            },
            operator="bench",
        )
        created.append((res["emp_no"], res["event_id"]))

    # 读取事件产生时间（MySQL 事务内写入时间）
    event_ids = [e[1] for e in created]
    created_at = {}
    with conn.cursor() as cur:
        for i in range(0, len(event_ids), 500):
            chunk = event_ids[i:i + 500]
            placeholders = ",".join(["%s"] * len(chunk))
            cur.execute(
                "SELECT event_id, created_at FROM outbox_events WHERE event_id IN (%s)"
                % placeholders,
                chunk,
            )
            for row in cur.fetchall():
                created_at[int(row["event_id"])] = row["created_at"]

    # 轮询 MongoDB，记录每个工号首次被投影的时刻
    pending = {emp_no: event_id for emp_no, event_id in created}
    observed = {}
    deadline = time.time() + 60
    coll = mdb["emp_wide"]
    while pending and time.time() < deadline:
        ids = list(pending.keys())[:500]
        for doc in coll.find({"emp_no": {"$in": ids}}, {"_id": 0, "emp_no": 1}):
            emp_no = int(doc["emp_no"])
            if emp_no in pending:
                observed[emp_no] = datetime.now()
                pending.pop(emp_no, None)
        if pending:
            time.sleep(0.02)

    latencies = []
    for emp_no, event_id in created:
        base = created_at.get(event_id)
        seen = observed.get(emp_no)
        if base and seen:
            latencies.append(max(0.0, (seen - base).total_seconds()))

    if not latencies:
        print("  未采集到延迟样本（Worker 可能未运行）")
        return {"ok": False, "p50": 0.0, "p95": 0.0, "count": 0}

    p50 = percentile(latencies, 0.50)
    p95 = percentile(latencies, 0.95)
    ok = p95 < PROJ_P95_LIMIT_S and not pending
    print("  样本 %s 条，P50=%.3fs P95=%.3fs（要求 P95 < %.1fs），未投影 %s 条 → %s"
          % (len(latencies), p50, p95, PROJ_P95_LIMIT_S, len(pending), "PASS" if ok else "FAIL"))
    return {"ok": ok, "p50": p50, "p95": p95, "count": len(latencies)}


# ---------------------------------------------------------------------------
# D) Worker 停机 / 重启追平积压
# ---------------------------------------------------------------------------
def test_worker_restart(conn, mdb, worker, count=200, timeout=60):
    """模拟 Worker 停机后重启，验证积压事件被追平。"""
    print("\n==== D) Worker 停机后重启追平积压（%s 条）====" % count)
    departments = employee_service.list_departments()
    dept_ids = [int(d["dept_id"]) for d in departments]

    worker.stop()
    print("  Worker 已停机")

    emp_nos = []
    for i in range(count):
        res = employee_service.create_employee(
            {
                "name": "%s积压%05d" % (NAME_PREFIX, i),
                "dept_id": random.choice(dept_ids),
                "salary": round(random.uniform(8000, 30000), 2),
                "hire_date": random_hire_date().strftime("%Y-%m-%d"),
            },
            operator="bench",
        )
        emp_nos.append(res["emp_no"])

    backlog = pending_count(conn)
    projected = mdb["emp_wide"].count_documents({"emp_no": {"$in": emp_nos}})
    print("  停机期间积压 PENDING=%s 条，MongoDB 已投影=%s 条（预期 0）" % (backlog, projected))
    stopped_ok = backlog >= count and projected == 0

    worker.start()
    print("  Worker 已重启，等待追平...")
    drained, cost = wait_drained(conn, timeout, label="停机积压")
    projected_after = mdb["emp_wide"].count_documents({"emp_no": {"$in": emp_nos}})
    print("  追平耗时 %.2fs，MongoDB 已投影=%s / %s" % (cost, projected_after, count))

    ok = stopped_ok and drained and projected_after == count
    print("  结果: %s" % ("PASS" if ok else "FAIL"))
    return {
        "ok": ok,
        "backlog": backlog,
        "projected_while_stopped": projected,
        "catch_up_seconds": cost,
        "projected_after": projected_after,
    }


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="员工信息管理系统压测脚本")
    parser.add_argument("--threads", type=int, default=10, help="并发新增线程数")
    parser.add_argument("--bulk", type=int, default=10000, help="批量造数条数")
    parser.add_argument("--skip-bulk", action="store_true", help="跳过批量造数")
    parser.add_argument("--sample", type=int, default=300, help="延迟采样条数")
    parser.add_argument("--rounds", type=int, default=200, help="每种列表查询重复次数")
    parser.add_argument("--backlog", type=int, default=200, help="停机积压事件条数")
    parser.add_argument("--no-manage-worker", action="store_true",
                        help="不由脚本管理 Worker（需自行保证 Worker 已运行），并跳过停机/重启项")
    args = parser.parse_args()

    print("MySQL: %s:%s/%s" % (Config.MYSQL_HOST, Config.MYSQL_PORT, Config.MYSQL_DB))
    print("MongoDB: %s/%s" % (Config.MONGO_URI, Config.MONGO_DB))

    if not db.mysql_available():
        print("MySQL 不可用，终止")
        sys.exit(2)
    if not db.mongo_available():
        print("MongoDB 不可用，终止")
        sys.exit(2)

    conn = mysql_connect()
    mdb = mongo_connect()
    worker = None if args.no_manage_worker else WorkerProcess()
    if worker:
        worker.start()
        print("已由脚本启动独立 Worker（PID %s）" % worker.proc.pid)
    else:
        print("未管理 Worker：请确保独立 Worker 正在运行")

    report = {}
    try:
        report["concurrent_create"] = test_concurrent_create(args.threads)

        if not args.skip_bulk:
            bulk_insert(conn, args.bulk)
            print("  等待 Worker 投影 %s 条事件..." % args.bulk)
            drained, cost = wait_drained(conn, 300, label="批量造数")
            print("  投影追平耗时 %.2fs（追平=%s）" % (cost, drained))

        report["list_query"] = test_list_query_performance(mdb, args.rounds)
        report["projection_latency"] = test_projection_latency(conn, mdb, args.sample)

        if worker:
            report["worker_restart"] = test_worker_restart(conn, mdb, worker, args.backlog)
    finally:
        if worker:
            worker.stop()
        conn.close()

    print("\n==== 压测汇总 ====")
    for key, value in report.items():
        print("  %-20s %s" % (key, "PASS" if value.get("ok") else "FAIL"))

    all_ok = all(v.get("ok") for v in report.values())
    print("\n总体结果: %s" % ("全部通过" if all_ok else "存在未通过项"))
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
