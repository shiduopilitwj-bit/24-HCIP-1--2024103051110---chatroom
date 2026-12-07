"""数据访问层：集中封装 MySQL 连接池（权威库）与 MongoDB 客户端（派生读库）。

分层红线：
1. 仅 services/ 业务层可以调用本模块；视图层（app.py 与模板）不得出现任何数据库客户端。
2. 事务边界只覆盖 MySQL：写操作必须通过 transaction() 上下文完成，
   严禁在业务接口内直接双写 MongoDB。
3. MongoDB 在本项目中是只读投影：查询侧只读，写入只允许由 outbox_worker 投影。
"""

import logging
import queue
import threading
from contextlib import contextmanager

import pymysql
from pymongo import MongoClient
from pymysql.cursors import DictCursor

from config import Config

logger = logging.getLogger(__name__)


class MySQLUnavailable(RuntimeError):
    """MySQL 连接失败 / 超时 / 服务不可用时抛出。"""


class MongoUnavailable(RuntimeError):
    """MongoDB 连接失败时抛出。"""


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
        """新建一条 MySQL 连接（默认自动提交，字典游标）。"""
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
            read_timeout=10,
            write_timeout=10,
        )

    def acquire(self):
        """获取一条可用连接；池满且无空闲时最多等待 5 秒。"""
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
            conn = self._idle.get(timeout=5)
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


def _run(fn):
    """统一的连接获取/归还与异常包装逻辑（只读或单条自动提交写）。"""
    conn = None
    broken = False
    try:
        conn = _pool.acquire()
        return fn(conn)
    except MySQLUnavailable:
        raise
    except pymysql.MySQLError as exc:
        broken = True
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
    """执行单条写语句（自动提交），返回受影响行数。"""

    def run(conn):
        with conn.cursor() as cur:
            return cur.execute(sql, params)

    return _run(run)


@contextmanager
def transaction():
    """MySQL 本地事务上下文：成功提交，异常回滚。

    用法：
        with transaction() as cur:
            cur.execute(...)
            cur.execute(...)   # 业务写 + outbox_events 写入同一事务
    事务边界只覆盖 MySQL，MongoDB 投影由 outbox_worker 异步完成。
    """
    conn = None
    broken = False
    try:
        conn = _pool.acquire()
        conn.autocommit(False)  # 显式开启事务
        cur = conn.cursor()
        try:
            yield cur
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                broken = True
            raise
        finally:
            try:
                cur.close()
            except Exception:
                pass
    except MySQLUnavailable:
        raise
    except pymysql.MySQLError as exc:
        broken = True
        raise MySQLUnavailable("MySQL 事务执行失败: %s" % exc) from exc
    finally:
        if conn is not None:
            try:
                conn.autocommit(True)
            except Exception:
                broken = True
            _pool.release(conn, broken=broken)


def mysql_available():
    """探测 MySQL 是否可用。"""
    try:
        query_one("SELECT 1 AS ok")
        return True
    except Exception:
        return False


# ---------------------------------------------------------------------------
# MongoDB 客户端（派生读库）
# ---------------------------------------------------------------------------
_mongo_client = None
_mongo_lock = threading.Lock()


def get_mongo_client():
    """返回全局 MongoClient（惰性创建，线程安全）。"""
    global _mongo_client
    if _mongo_client is None:
        with _mongo_lock:
            if _mongo_client is None:
                _mongo_client = MongoClient(
                    Config.MONGO_URI,
                    serverSelectionTimeoutMS=Config.MONGO_TIMEOUT_MS,
                    connectTimeoutMS=Config.MONGO_TIMEOUT_MS,
                    socketTimeoutMS=10000,
                    tz_aware=False,
                )
    return _mongo_client


def get_mongo_db():
    """返回派生读库 Database 对象。"""
    return get_mongo_client()[Config.MONGO_DB]


def get_collection(name):
    """返回指定集合对象。"""
    return get_mongo_db()[name]


def mongo_available():
    """探测 MongoDB 是否可用。"""
    try:
        get_mongo_client().admin.command("ping")
        return True
    except Exception:
        return False
