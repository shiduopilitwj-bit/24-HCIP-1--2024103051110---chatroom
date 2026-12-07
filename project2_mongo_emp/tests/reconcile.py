"""双库对账脚本：比对 MySQL 权威库与 MongoDB 派生库的差异。

对账内容：
    1) 工号集合：MySQL 有而 MongoDB 没有 → 缺档；MongoDB 有而 MySQL 没有 → 幽灵档；
    2) 薪资：同一工号两边 salary 不一致；
    3) 在职状态：同一工号两边 status 不一致；
    4) 部门统计（可选）：dept_stats 与 MySQL 实时聚合结果不一致。

正常情况下差异清单为 0；若刚写入数据，Worker 尚未投影完成，
可用 --wait 等待 Outbox 追平后再对账。

用法：
    python tests/reconcile.py
    python tests/reconcile.py --wait 30
    python tests/reconcile.py --skip-stats
"""

import argparse
import json
import os
import sys
import time

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_DIR = os.path.join(BASE_DIR, "src")
for path in (BASE_DIR, SRC_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

import pymysql  # noqa: E402
from dotenv import load_dotenv  # noqa: E402
from pymongo import MongoClient  # noqa: E402

load_dotenv(os.path.join(BASE_DIR, ".env"))


def _env_int(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def mysql_connect():
    """连接 MySQL 权威库。"""
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=_env_int("MYSQL_PORT", 3306),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DB", "emp_mgmt"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=5,
    )


def mongo_connect():
    """连接 MongoDB 派生库。"""
    client = MongoClient(
        os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"),
        serverSelectionTimeoutMS=5000,
    )
    return client[os.getenv("MONGO_DB", "emp_mgmt")]


def wait_outbox_drained(conn, timeout):
    """等待 Outbox 中 PENDING 事件清零，返回是否在超时前追平。"""
    deadline = time.time() + max(0.0, float(timeout))
    while True:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING'")
            pending = int(cur.fetchone()["cnt"])
        if pending == 0:
            return True
        if time.time() >= deadline:
            print("等待超时，仍有 %s 条 PENDING 事件未投递" % pending)
            return False
        time.sleep(0.5)


def load_mysql_employees(conn):
    """读取 MySQL 全量员工（工号 → 关键字段）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT e.emp_no, e.name, e.salary, e.status, d.dept_name
            FROM employees e
            JOIN departments d ON d.dept_id = e.dept_id
            """
        )
        rows = cur.fetchall()
    return {int(r["emp_no"]): r for r in rows}


def load_mongo_employees(mdb):
    """读取 MongoDB emp_wide 全量文档（工号 → 关键字段）。"""
    docs = mdb["emp_wide"].find(
        {}, {"_id": 0, "emp_no": 1, "name": 1, "salary": 1, "status": 1, "dept_name": 1}
    )
    return {int(d["emp_no"]): d for d in docs}


def compare_employees(mysql_rows, mongo_rows):
    """比对新工号集合、薪资、在职状态，返回差异清单。"""
    diffs = []

    mysql_ids = set(mysql_rows.keys())
    mongo_ids = set(mongo_rows.keys())

    for emp_no in sorted(mysql_ids - mongo_ids):
        diffs.append(
            {
                "type": "MISSING_IN_MONGO",
                "emp_no": emp_no,
                "detail": "MySQL 存在但 MongoDB 缺档（Worker 可能尚未投影）",
            }
        )

    for emp_no in sorted(mongo_ids - mysql_ids):
        diffs.append(
            {
                "type": "EXTRA_IN_MONGO",
                "emp_no": emp_no,
                "detail": "MongoDB 存在但 MySQL 无此工号（幽灵档）",
            }
        )

    for emp_no in sorted(mysql_ids & mongo_ids):
        m_row = mysql_rows[emp_no]
        d_row = mongo_rows[emp_no]

        if abs(float(m_row["salary"]) - float(d_row.get("salary") or 0)) > 0.001:
            diffs.append(
                {
                    "type": "SALARY_MISMATCH",
                    "emp_no": emp_no,
                    "detail": "MySQL=%s MongoDB=%s" % (m_row["salary"], d_row.get("salary")),
                }
            )

        if str(m_row["status"]) != str(d_row.get("status")):
            diffs.append(
                {
                    "type": "STATUS_MISMATCH",
                    "emp_no": emp_no,
                    "detail": "MySQL=%s MongoDB=%s" % (m_row["status"], d_row.get("status")),
                }
            )

    return diffs


def compare_dept_stats(conn, mdb, only_active=True):
    """比对 dept_stats 与 MySQL 实时聚合结果。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT d.dept_name,
                   COUNT(e.emp_no) AS emp_count,
                   COALESCE(AVG(e.salary), 0) AS avg_salary,
                   COALESCE(MAX(e.salary), 0) AS max_salary,
                   COALESCE(MIN(e.salary), 0) AS min_salary
            FROM departments d
            LEFT JOIN employees e
                   ON e.dept_id = d.dept_id
                  AND (%s = 0 OR e.status = '在职')
            GROUP BY d.dept_id, d.dept_name
            """,
            (1 if only_active else 0,),
        )
        mysql_stats = {r["dept_name"]: r for r in cur.fetchall()}

    mongo_stats = {d["dept_name"]: d for d in mdb["dept_stats"].find({}, {"_id": 0})}

    diffs = []
    for name, row in sorted(mysql_stats.items()):
        doc = mongo_stats.get(name)
        if not doc:
            diffs.append(
                {
                    "type": "STATS_MISSING",
                    "dept_name": name,
                    "detail": "dept_stats 缺少该部门统计",
                }
            )
            continue
        if int(row["emp_count"]) != int(doc.get("emp_count") or 0):
            diffs.append(
                {
                    "type": "STATS_COUNT_MISMATCH",
                    "dept_name": name,
                    "detail": "MySQL=%s MongoDB=%s" % (row["emp_count"], doc.get("emp_count")),
                }
            )
        for key in ("avg_salary", "max_salary", "min_salary"):
            if abs(float(row[key]) - float(doc.get(key) or 0)) > 0.01:
                diffs.append(
                    {
                        "type": "STATS_%s_MISMATCH" % key.upper(),
                        "dept_name": name,
                        "detail": "MySQL=%s MongoDB=%s" % (row[key], doc.get(key)),
                    }
                )
    return diffs


def main():
    parser = argparse.ArgumentParser(description="MySQL / MongoDB 双库对账")
    parser.add_argument("--wait", type=float, default=0.0, help="对账前等待 Outbox 追平的秒数")
    parser.add_argument("--skip-stats", action="store_true", help="跳过 dept_stats 对账")
    args = parser.parse_args()

    conn = mysql_connect()
    mdb = mongo_connect()

    try:
        if args.wait > 0:
            print("等待 Outbox 追平（最多 %.1fs）..." % args.wait)
            wait_outbox_drained(conn, args.wait)

        mysql_rows = load_mysql_employees(conn)
        mongo_rows = load_mongo_employees(mdb)
        print("MySQL 员工数: %s，MongoDB emp_wide 文档数: %s" % (len(mysql_rows), len(mongo_rows)))

        diffs = compare_employees(mysql_rows, mongo_rows)
        if not args.skip_stats:
            diffs.extend(compare_dept_stats(conn, mdb))

        print("\n==== 差异清单（共 %s 项）====" % len(diffs))
        if diffs:
            for item in diffs:
                print(json.dumps(item, ensure_ascii=False))
            print("\n对账结果：存在差异，请检查 Worker 是否运行或事件是否 FAILED")
            sys.exit(1)

        print("对账结果：差异为 0，双库一致")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
