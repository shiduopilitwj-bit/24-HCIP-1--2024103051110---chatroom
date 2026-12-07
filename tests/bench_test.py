"""并发与性能压测脚本（需先启动服务：python src/app.py）。

验收项：
    1) 10 线程并发登录同一昵称，验证仅 1 次成功（SADD 原子占位）；
    2) 连续发送 300 条消息，验证 Redis 热窗口长度不超过 200（Lua 内 LTRIM 0 199）；
    3) 累计 1000 条消息，统计发送接口 P95 响应时间（要求 < 100ms）；
    4) 统计消息落库时延（从发出请求到 MySQL 可见，要求 P95 < 3s）；
    5) 同一昵称相同内容 120 秒内重复发送，验证 Lua 限流返回剩余 TTL；
    6) /api/history 主键 id 游标分页：每页 <= 20、页间 id 严格递减、最早一页有提示；
    7) /api/metrics 架构监控接口可用，且归档队列最终归零。

落库时延的测量方式：
    发送期间由后台监控线程持续轮询 MySQL（每 50ms 一次），
    记录每条消息“发出请求 → 数据库可见”的真实时延，
    避免等全部发送结束后才开始统计而造成的虚高。

用法：
    python tests/bench_test.py
    python tests/bench_test.py --base-url http://127.0.0.1:5001
"""

import argparse
import os
import sys
import threading
import time
import uuid

import pymysql
import redis
import requests
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(BASE_DIR, ".env"))

HOT_KEY = "chat:hot_msgs"
QUEUE_KEY = "chat:archive_queue"
PROCESSING_KEY = "chat:archive_processing"
HOT_MAX = 200
LOGIN_THREADS = 10
SEQ_MESSAGES = 300
TOTAL_MESSAGES = 1000
CONCURRENT_WORKERS = 10
HISTORY_PAGE_SIZE = 20

SEND_P95_LIMIT_MS = 100.0
LANDING_P95_LIMIT_S = 3.0
LANDING_WAIT_S = 15.0


def _env_int(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def mysql_connect():
    """连接 MySQL，用于校验消息是否已落库。"""
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=_env_int("MYSQL_PORT", 3306),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DB", "chat_room"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=5,
    )


def redis_connect():
    """连接 Redis，用于校验热窗口长度。"""
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "127.0.0.1"),
        port=_env_int("REDIS_PORT", 6379),
        db=_env_int("REDIS_DB", 0),
        password=os.getenv("REDIS_PASSWORD") or None,
        decode_responses=True,
        socket_timeout=5,
    )


def percentile(values, pct):
    """计算百分位（最近秩法）。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = int(round((len(ordered) - 1) * pct))
    return ordered[max(0, min(index, len(ordered) - 1))]


# ---------------------------------------------------------------------------
# 1) 并发登录
# ---------------------------------------------------------------------------
def test_concurrent_login(base_url, nickname):
    """10 线程同时登录同一昵称，返回 (成功次数, 成功者的 Token Cookie)。"""
    barrier = threading.Barrier(LOGIN_THREADS)
    lock = threading.Lock()
    successes = []

    def worker():
        session = requests.Session()
        barrier.wait()  # 让所有线程在同一时刻发起请求
        try:
            resp = session.post(
                base_url + "/login", json={"nickname": nickname}, timeout=10
            )
            ok = resp.status_code == 200 and bool(resp.json().get("ok"))
        except Exception:
            ok = False
        with lock:
            if ok:
                successes.append(session.cookies.get("chat_token"))

    threads = [threading.Thread(target=worker) for _ in range(LOGIN_THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    return len(successes), (successes[0] if successes else None)


# ---------------------------------------------------------------------------
# 2) 发送消息
# ---------------------------------------------------------------------------
def send_messages(base_url, cookie, nickname, indices, workers, results, lock, tracker):
    """按 workers 个线程发送 indices 指定的若干条消息。

    results: {"records": [...], "failures": int, "errors": [...]}
    tracker: 可选回调 (msg_uuid, 发出时刻) 用于登记落库监控
    """
    chunks = [indices[i::workers] for i in range(workers)]

    def worker(chunk):
        session = requests.Session()
        session.cookies.set("chat_token", cookie)
        for idx in chunk:
            content = "bench-%s-%d-%s" % (nickname, idx, uuid.uuid4().hex[:8])
            start_wall = time.time()
            start = time.perf_counter()
            try:
                resp = session.post(
                    base_url + "/api/send", json={"content": content}, timeout=10
                )
                elapsed_ms = (time.perf_counter() - start) * 1000
                if resp.status_code != 200:
                    with lock:
                        results["failures"] += 1
                        results["errors"].append(resp.text[:160])
                    continue
                msg_uuid = (resp.json().get("message") or {}).get("msg_uuid")
            except Exception as exc:
                with lock:
                    results["failures"] += 1
                    results["errors"].append(str(exc)[:160])
                continue

            if tracker and msg_uuid:
                tracker(msg_uuid, start_wall)
            with lock:
                results["records"].append(
                    {
                        "uuid": msg_uuid,
                        "latency_ms": elapsed_ms,
                        "start_wall": start_wall,
                    }
                )

    threads = [threading.Thread(target=worker, args=(chunk,)) for chunk in chunks if chunk]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


# ---------------------------------------------------------------------------
# 3) 落库时延监控
# ---------------------------------------------------------------------------
class LandingMonitor:
    """后台轮询 MySQL，实时记录每条消息“发出请求 → 落库可见”的时延。"""

    def __init__(self, conn):
        self.conn = conn
        self.lock = threading.Lock()
        self.pending = {}    # msg_uuid -> 发出时刻
        self.latencies = {}  # msg_uuid -> 时延（秒）
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._loop, name="landing-monitor", daemon=True)

    def start(self):
        self.thread.start()

    def track(self, msg_uuid, start_wall):
        with self.lock:
            self.pending[msg_uuid] = start_wall

    def _loop(self):
        while True:
            with self.lock:
                batch = list(self.pending.keys())[:500]

            if batch:
                placeholders = ",".join(["%s"] * len(batch))
                try:
                    with self.conn.cursor() as cur:
                        cur.execute(
                            "SELECT msg_uuid FROM messages WHERE msg_uuid IN (%s)"
                            % placeholders,
                            batch,
                        )
                        found = [row["msg_uuid"] for row in cur.fetchall()]
                except Exception:
                    found = []
                if found:
                    now = time.time()
                    with self.lock:
                        for msg_uuid in found:
                            start_wall = self.pending.pop(msg_uuid, None)
                            if start_wall is not None:
                                self.latencies[msg_uuid] = now - start_wall

            if self.stop_event.is_set():
                with self.lock:
                    if not self.pending:
                        break
            time.sleep(0.05)

    def finish(self, timeout=LANDING_WAIT_S):
        """停止监控并等待剩余消息落库（最多等待 timeout 秒）。"""
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.lock:
                if not self.pending:
                    break
            time.sleep(0.05)
        self.stop_event.set()
        self.thread.join(timeout=5)
        with self.lock:
            return list(self.latencies.values()), list(self.pending.keys())


# ---------------------------------------------------------------------------
# 4) Lua 限流 / id 游标分页 / 架构监控
# ---------------------------------------------------------------------------
def test_rate_limit(base_url, cookie):
    """同一昵称相同内容连发两次，第二次应被 Lua 限流并返回剩余 TTL。"""
    session = requests.Session()
    session.cookies.set("chat_token", cookie)
    content = "ratelimit-%s" % uuid.uuid4().hex[:8]

    first = session.post(base_url + "/api/send", json={"content": content}, timeout=10)
    second = session.post(base_url + "/api/send", json={"content": content}, timeout=10)

    ok = first.status_code == 200 and second.status_code == 400
    ttl = 0
    if second.status_code == 400:
        ttl = int((second.json() or {}).get("ttl") or 0)
        ok = ok and ttl > 0
    return ok, ttl


def test_history_cursor(base_url, cookie):
    """校验 /api/history 主键 id 游标分页：页间 id 严格递减、最早一页有提示。"""
    session = requests.Session()
    session.cookies.set("chat_token", cookie)

    resp = session.get(base_url + "/api/history", timeout=10)
    if resp.status_code != 200:
        return False, "首页请求失败：%s" % resp.status_code
    page1 = resp.json()
    ids1 = [m.get("id") for m in page1.get("messages") or []]
    if not ids1:
        return False, "首页为空"
    if len(ids1) > HISTORY_PAGE_SIZE or ids1 != sorted(ids1, reverse=True):
        return False, "首页条数或顺序异常"

    cursor = page1.get("next_before_id")
    resp2 = session.get(
        base_url + "/api/history", params={"before_id": cursor}, timeout=10
    )
    if resp2.status_code != 200:
        return False, "第二页请求失败：%s" % resp2.status_code
    page2 = resp2.json()
    ids2 = [m.get("id") for m in page2.get("messages") or []]
    if ids2 and max(ids2) >= min(ids1):
        return False, "第二页 id 未严格小于第一页"
    if page2.get("has_more"):
        return True, "首页 %d 条 / 第二页 %d 条，id 严格递减" % (len(ids1), len(ids2))
    if not page2.get("earliest") or not page2.get("tip"):
        return False, "最早一页缺少明确提示"
    return True, "首页 %d 条 / 第二页 %d 条，已到最早并返回提示" % (len(ids1), len(ids2))


def test_metrics(base_url, cookie):
    """校验 /api/metrics 返回监控指标，且归档队列最终排空。

    归档为异步消费，这里最多等待 5 秒让 Worker 排空队列。
    """
    session = requests.Session()
    session.cookies.set("chat_token", cookie)

    data = None
    deadline = time.time() + 5.0
    while time.time() < deadline:
        resp = session.get(base_url + "/api/metrics", timeout=10)
        if resp.status_code != 200:
            return False, "状态码 %s" % resp.status_code
        data = resp.json()
        if not data.get("archive_pending") and not data.get("archive_processing"):
            break
        time.sleep(0.2)

    required = (
        "hot_len",
        "hot_max",
        "archive_pending",
        "archive_processing",
        "archived_total",
        "persistent_ok",
    )
    missing = [field for field in required if field not in data]
    if missing:
        return False, "缺少字段 %s" % missing
    if data["hot_len"] > data["hot_max"]:
        return False, "热窗口超限 %d" % data["hot_len"]
    if data["archive_pending"] or data["archive_processing"]:
        return False, "归档队列未排空（待处理 %d / 处理中 %d）" % (
            data["archive_pending"],
            data["archive_processing"],
        )
    return True, "热窗口 %d/%d，已归档 %d，队列已排空" % (
        data["hot_len"],
        data["hot_max"],
        data["archived_total"],
    )


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Redis 聊天室并发与性能压测")
    parser.add_argument("--base-url", default="http://127.0.0.1:5001")
    args = parser.parse_args()
    base_url = args.base_url.rstrip("/")

    try:
        requests.get(base_url + "/login", timeout=5)
    except Exception as exc:
        print("[FAIL] 无法访问 %s：%s" % (base_url, exc))
        print("       请先启动服务：python src/app.py")
        return 2

    try:
        conn = mysql_connect()
    except Exception as exc:
        print("[FAIL] 无法连接 MySQL，无法统计落库时延：%s" % exc)
        return 1

    monitor = LandingMonitor(conn)
    monitor.start()

    nickname = "bench_%s_%s" % (time.strftime("%m%d%H%M%S"), uuid.uuid4().hex[:4])

    print("=" * 66)
    print("Redis 聊天室压测开始（昵称：%s）" % nickname)
    print("=" * 66)

    # ---- 1) 并发登录 ----
    login_ok, cookie = test_concurrent_login(base_url, nickname)
    login_pass = login_ok == 1
    print(
        "[1] %d 线程并发登录同一昵称：成功 %d 次 → %s"
        % (LOGIN_THREADS, login_ok, "PASS" if login_pass else "FAIL")
    )
    if not cookie:
        print("无法取得有效会话，压测终止。")
        conn.close()
        return 1

    rds = redis_connect()
    lock = threading.Lock()

    # ---- 2) 连续发送 300 条 ----
    results = {"records": [], "failures": 0, "errors": []}
    send_messages(
        base_url,
        cookie,
        nickname,
        list(range(SEQ_MESSAGES)),
        1,
        results,
        lock,
        monitor.track,
    )
    hot_len = rds.llen(HOT_KEY)
    hot_pass = hot_len <= HOT_MAX and results["failures"] == 0
    print(
        "[2] 连续发送 %d 条：成功 %d 条，失败 %d 条，Redis 热窗口长度 %d（上限 %d）→ %s"
        % (
            SEQ_MESSAGES,
            len(results["records"]),
            results["failures"],
            hot_len,
            HOT_MAX,
            "PASS" if hot_pass else "FAIL",
        )
    )
    if results["errors"]:
        print("    失败样例：%s" % results["errors"][:2])

    # ---- 3) 补足到 1000 条，并发压测 ----
    rest = TOTAL_MESSAGES - SEQ_MESSAGES
    if rest > 0:
        send_messages(
            base_url,
            cookie,
            nickname,
            list(range(SEQ_MESSAGES, TOTAL_MESSAGES)),
            CONCURRENT_WORKERS,
            results,
            lock,
            monitor.track,
        )

    records = results["records"]
    latencies_ms = [r["latency_ms"] for r in records]
    send_p95 = percentile(latencies_ms, 0.95)
    send_pass = len(records) == TOTAL_MESSAGES and send_p95 < SEND_P95_LIMIT_MS
    print(
        "[3] 累计 %d 条消息：成功 %d 条，发送接口 P95 = %.2f ms（要求 < %.0f ms），"
        "P50 = %.2f ms，P99 = %.2f ms → %s"
        % (
            TOTAL_MESSAGES,
            len(records),
            send_p95,
            SEND_P95_LIMIT_MS,
            percentile(latencies_ms, 0.5),
            percentile(latencies_ms, 0.99),
            "PASS" if send_pass else "FAIL",
        )
    )
    print("    压测后 Redis 热窗口长度：%d" % rds.llen(HOT_KEY))

    # ---- 4) 落库时延 ----
    landing, missing = monitor.finish()
    conn.close()

    landing_p95 = percentile(landing, 0.95)
    landing_pass = not missing and landing_p95 < LANDING_P95_LIMIT_S
    print(
        "[4] 落库时延：已落库 %d 条，未落库 %d 条，P95 = %.3f s（要求 < %.1f s）→ %s"
        % (
            len(landing),
            len(missing),
            landing_p95,
            LANDING_P95_LIMIT_S,
            "PASS" if landing_pass else "FAIL",
        )
    )
    if missing:
        print("    未落库样例：%s" % missing[:5])

    # ---- 5) Lua 限流 ----
    limit_ok, limit_ttl = test_rate_limit(base_url, cookie)
    print(
        "[5] 相同内容 120 秒内重复发送：第二次被拒绝并返回剩余 TTL = %d 秒 → %s"
        % (limit_ttl, "PASS" if limit_ok else "FAIL")
    )

    # ---- 6) id 游标分页 ----
    cursor_ok, cursor_msg = test_history_cursor(base_url, cookie)
    print("[6] 历史 id 游标分页：%s → %s" % (cursor_msg, "PASS" if cursor_ok else "FAIL"))

    # ---- 7) 架构监控接口 ----
    metrics_ok, metrics_msg = test_metrics(base_url, cookie)
    print("[7] /api/metrics：%s → %s" % (metrics_msg, "PASS" if metrics_ok else "FAIL"))

    all_pass = (
        login_pass
        and hot_pass
        and send_pass
        and landing_pass
        and limit_ok
        and cursor_ok
        and metrics_ok
    )
    print("=" * 66)
    print("压测结论：%s" % ("全部通过 [PASS]" if all_pass else "存在未通过项 [FAIL]"))
    print("=" * 66)
    return 0 if all_pass else 1


if __name__ == "__main__":
    sys.exit(main())
