"""数据访问层：集中封装 MySQL 连接池与 Redis 客户端。

分层红线：
1. 仅 services/ 业务层可以调用本模块；视图层（app.py 与模板）不得出现任何数据库客户端。
2. MySQL 的连接/查询异常统一包装为 MySQLUnavailable，交给上层执行“持久层降级”逻辑。
3. Redis 作为实时层始终在线，若其不可用会抛出原生 RedisError，由 Flask 统一兜底。
"""

import logging
import queue
import threading
import time

import pymysql
import redis
from pymysql.cursors import DictCursor

from config import Config

logger = logging.getLogger(__name__)


class MySQLUnavailable(RuntimeError):
    """MySQL 连接失败 / 超时 / 服务不可用时抛出，用于触发降级。"""


class MySQLPool:
    """轻量级 MySQL 连接池。

    采用“按需创建 + 空闲复用”的方式，最多 MYSQL_POOL_SIZE 条连接，
    避免每个请求新建连接带来的握手开销。
    """

    def __init__(self, size):
        self._idle = queue.Queue()
        self._max_size = max(1, int(size))
        self._created = 0
        self._lock = threading.Lock()

    def _connect(self):
        """新建一条 MySQL 连接（自动提交，字典游标）。"""
        return pymysql.connect(
            host=Config.MYSQL_HOST,
            port=Config.MYSQL_PORT,
            user=Config.MYSQL_USER,
            password=Config.MYSQL_PASSWORD,
            database=Config.MYSQL_DB,
            charset="utf8mb4",
            cursorclass=DictCursor,
            autocommit=True,
            connect_timeout=3,
            read_timeout=5,
            write_timeout=5,
        )

    def acquire(self):
        """获取一条可用连接；池满且无空闲时最多等待 2 秒。"""
        # 1) 优先复用空闲连接
        try:
            conn = self._idle.get_nowait()
        except queue.Empty:
            conn = None
        if conn is not None:
            try:
                conn.ping(reconnect=True)
                return conn
            except Exception:
                self._drop(conn)

        # 2) 池未达到上限则新建
        with self._lock:
            if self._created < self._max_size:
                self._created += 1
                try:
                    return self._connect()
                except Exception as exc:
                    self._created -= 1
                    raise MySQLUnavailable("MySQL 连接失败: %s" % exc) from exc

        # 3) 池已满，等待其他请求归还连接
        try:
            conn = self._idle.get(timeout=2)
        except queue.Empty as exc:
            raise MySQLUnavailable("MySQL 连接池繁忙，请稍后重试") from exc
        try:
            conn.ping(reconnect=True)
        except Exception as exc:
            self._drop(conn)
            raise MySQLUnavailable("MySQL 连接已失效: %s" % exc) from exc
        return conn

    def release(self, conn, broken=False):
        """归还连接；broken=True 表示连接已损坏，直接销毁。"""
        if conn is None:
            return
        if broken:
            self._drop(conn)
            return
        try:
            self._idle.put_nowait(conn)
        except queue.Full:
            self._drop(conn)

    def _drop(self, conn):
        try:
            conn.close()
        except Exception:
            pass
        with self._lock:
            if self._created > 0:
                self._created -= 1


_pool = MySQLPool(Config.MYSQL_POOL_SIZE)

# MySQL 可用性缓存：避免每个请求都去探测
_state_lock = threading.Lock()
_mysql_available = None  # None=未知, True=可用, False=不可用
_last_probe = 0.0


def _mark_available(value):
    global _mysql_available, _last_probe
    with _state_lock:
        _mysql_available = value
        _last_probe = time.time()


def mysql_available(probe_interval=3.0):
    """探测 MySQL 是否可用（结果缓存 probe_interval 秒）。

    视图层通过 health_service 间接调用，用于展示“持久层降级”提示。
    """
    now = time.time()
    with _state_lock:
        if _mysql_available is True:
            return True
        if _mysql_available is False and now - _last_probe < probe_interval:
            return False

    conn = None
    ok = False
    try:
        conn = _pool.acquire()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        ok = True
    except Exception:
        ok = False
    finally:
        if conn is not None:
            _pool.release(conn, broken=not ok)

    _mark_available(ok)
    return ok


def _run(fn):
    """统一的连接获取/归还与异常包装逻辑。"""
    conn = None
    broken = False
    try:
        conn = _pool.acquire()
        return fn(conn)
    except MySQLUnavailable:
        _mark_available(False)
        raise
    except pymysql.MySQLError as exc:
        broken = True
        _mark_available(False)
        raise MySQLUnavailable("MySQL 查询失败: %s" % exc) from exc
    finally:
        if conn is not None:
            _pool.release(conn, broken=broken)


def query_all(sql, params=None):
    """查询多行，返回字典列表。"""

    def run(conn):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    return _run(run)


def query_one(sql, params=None):
    """查询单行，返回字典或 None。"""

    def run(conn):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    return _run(run)


def execute(sql, params=None):
    """执行单条写语句，返回受影响行数。"""

    def run(conn):
        with conn.cursor() as cur:
            return cur.execute(sql, params)

    return _run(run)


def execute_many(sql, seq_of_params):
    """执行批量写语句（用于归档 Worker 批量 INSERT IGNORE）。"""

    def run(conn):
        with conn.cursor() as cur:
            return cur.executemany(sql, seq_of_params)

    return _run(run)


# ---------------------------------------------------------------------------
# Redis 客户端（decode_responses=True，业务层直接拿到 str）
# ---------------------------------------------------------------------------
_redis_client = redis.Redis(
    host=Config.REDIS_HOST,
    port=Config.REDIS_PORT,
    db=Config.REDIS_DB,
    password=Config.REDIS_PASSWORD or None,
    decode_responses=True,
    socket_timeout=3,
    socket_connect_timeout=3,
    health_check_interval=30,
)


def get_redis():
    """返回全局 Redis 客户端。"""
    return _redis_client


def redis_available():
    """探测 Redis 是否可用。"""
    try:
        return bool(_redis_client.ping())
    except Exception:
        return False
