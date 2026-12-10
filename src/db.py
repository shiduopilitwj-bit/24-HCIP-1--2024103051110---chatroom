"""数据访问层：集中封装 MySQL 连接池与 Redis 客户端。

============================================================================
一、职责边界（分层红线）
============================================================================
1. 本模块是整个项目里【唯一】允许出现 pymysql / redis 客户端调用的地方
   （tests/ 下的测试脚本除外）。
   - 业务层（src/services/）通过本模块提供的函数访问数据库；
   - 视图层（src/app.py 与 templates/）一律不得 import 本模块，
     只能调用 services/ 里的业务函数，否则违反“视图层禁止直连数据库”的红线。
2. MySQL 的连接失败、超时、服务不可用等异常，统一包装为 MySQLUnavailable，
   业务层捕获它即可执行“持久层降级”逻辑（例如历史消息暂不可查、实时聊天继续）。
3. Redis 属于实时层，设计上要求始终在线；若不可用会抛出原生 RedisError，
   由 Flask 的统一错误处理兜底（500 页面），不做静默降级。

============================================================================
二、两个存储的角色
============================================================================
- MySQL 8.0（权威持久层）：保存账号、消息归档、审计日志。
  提供事务、唯一约束、索引与历史分页能力。写入全部由后台归档线程完成
  （Write-Behind 模式），请求线程不直接写 MySQL。
- Redis（实时缓存与状态层）：保存热窗口（最近 200 条消息）、已注册昵称集合、
  在线状态、会话令牌、防刷屏限流标记、归档队列。请求线程只读写 Redis。

============================================================================
三、线程安全
============================================================================
- MySQLPool 使用 queue.Queue（本身线程安全）+ threading.Lock 保护连接计数，
  支持 Flask threaded=True 下的多线程并发访问。
- Redis 客户端是连接池化的全局单例，redis-py 内部保证线程安全。

============================================================================
四、对外接口速查
============================================================================
MySQL：
    query_all(sql, params)   -> list[dict]   查多行（历史分页、热窗口回源）
    query_one(sql, params)   -> dict | None  查单行（监控面板的 COUNT(*)）
    execute(sql, params)     -> int          单条写语句，返回受影响行数
    execute_many(sql, seq)   -> int          批量写（归档线程批量 INSERT IGNORE）
    mysql_available()        -> bool         探测 MySQL 是否可用（结果带缓存）
Redis：
    get_redis()              -> redis.Redis  取全局客户端
    redis_available()        -> bool         探测 Redis 是否可用
异常：
    MySQLUnavailable         MySQL 不可用（供业务层捕获后降级）

============================================================================
五、调用方（仅 services/）
============================================================================
auth_service     只用 Redis（登录占位、会话令牌、在线登记）
online_service   只用 Redis（在线集合与活跃时间）
message_service  Redis 为主；查历史与热窗口回源时读 MySQL
archive_worker   Redis 取队列任务 + MySQL 批量归档（唯一的 MySQL 写入点）
health_service   MySQL 探测与 COUNT(*)、Redis 指标读取
ai_service       只用 Redis（读上下文、写 AI 回复、入归档队列）
"""

import logging
import queue
import threading
import time

# pymysql：MySQL 驱动；DictCursor 让查询结果直接是 dict，业务层不用记字段顺序
import pymysql
import redis
from pymysql.cursors import DictCursor

# 连接信息全部来自 Config（最终读取项目根目录 .env），此处不出现任何硬编码密码
from config import Config

logger = logging.getLogger(__name__)


class MySQLUnavailable(RuntimeError):
    """MySQL 不可用异常（连接失败 / 超时 / 连接池繁忙 / SQL 执行出错）。

    为什么自定义异常：
    业务层不应该去捕获 pymysql 的各种底层异常（OperationalError、InterfaceError…），
    那样既啰嗦又容易漏判。这里把底层异常统一收敛成语义明确的一个异常，
    上层只需 `except MySQLUnavailable` 就能进入降级分支。
    """


class MySQLPool:
    """轻量级 MySQL 连接池。

    为什么自己实现：
    pymysql 没有内置连接池。若每个请求都新建连接，每次都要 TCP 握手 + 认证，
    高并发下开销明显且容易耗尽 MySQL 的 max_connections。

    设计要点：
    - 按需创建 + 空闲复用：最多 MYSQL_POOL_SIZE 条连接（默认 8，来自 .env）。
    - 取出连接时先 ping(reconnect=True) 探活，坏连接直接销毁，避免“拿到死连接”。
    - 归还时若标记 broken=True 则销毁不入池，防止坏连接被下一个请求复用。
    - 池满时最多等待 2 秒，超时抛 MySQLUnavailable，让上层降级而不是无限阻塞。
    """

    def __init__(self, size):
        # 空闲连接队列（线程安全）。连接用完放回这里等待复用
        self._idle = queue.Queue()
        # 池容量上限，至少为 1，防止 .env 配成 0 导致永远拿不到连接
        self._max_size = max(1, int(size))
        # 当前已创建的连接数（包含借出与空闲），用锁保护
        self._created = 0
        self._lock = threading.Lock()

    def _connect(self):
        """新建一条 MySQL 连接。

        关键参数说明：
        - charset=utf8mb4      支持 emoji 等 4 字节字符
        - cursorclass=DictCursor  查询结果为 dict，字段名即键
        - autocommit=True      单条写语句自动提交；批量归档靠 INSERT IGNORE 保证幂等，
                               因此不需要显式事务
        - connect_timeout=3    MySQL 宕机时最多卡 3 秒就失败，便于快速降级
        - read/write_timeout=5 慢查询不会拖死请求线程
        """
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
        """获取一条可用连接；池满且无空闲时最多等待 2 秒。

        三级获取策略：
        1) 优先复用空闲连接（并探活）
        2) 池未达上限则新建连接
        3) 池已满则等待其他请求归还，超时抛 MySQLUnavailable
        """
        # ---------- 1) 优先复用空闲连接 ----------
        try:
            conn = self._idle.get_nowait()
        except queue.Empty:
            conn = None
        if conn is not None:
            try:
                # ping(reconnect=True)：连接可能被服务端断开（如 wait_timeout 到期），
                # 这里主动探活；若已失效，pymysql 会尝试重连，重连失败则抛异常
                conn.ping(reconnect=True)
                return conn
            except Exception:
                # 探活失败：销毁这条坏连接，继续走新建流程
                self._drop(conn)

        # ---------- 2) 池未达到上限则新建 ----------
        # 加锁是为了保证 _created 的“检查 + 自增”不被打断，避免并发下超额创建
        with self._lock:
            if self._created < self._max_size:
                self._created += 1
                try:
                    return self._connect()
                except Exception as exc:
                    # 创建失败要回滚计数，否则池容量会被“幽灵占用”
                    self._created -= 1
                    raise MySQLUnavailable("MySQL 连接失败: %s" % exc) from exc

        # ---------- 3) 池已满，等待其他请求归还连接 ----------
        try:
            conn = self._idle.get(timeout=2)
        except queue.Empty as exc:
            # 2 秒内没人归还：不再继续阻塞，交给上层降级
            raise MySQLUnavailable("MySQL 连接池繁忙，请稍后重试") from exc
        try:
            conn.ping(reconnect=True)
        except Exception as exc:
            # 等到的连接是坏的：销毁并抛错，不把坏连接交给调用方
            self._drop(conn)
            raise MySQLUnavailable("MySQL 连接已失效: %s" % exc) from exc
        return conn

    def release(self, conn, broken=False):
        """归还连接；broken=True 表示连接已损坏，直接销毁。

        坏连接不入池的原因：否则下一个请求会拿到它，导致连环失败。
        """
        if conn is None:
            return
        if broken:
            self._drop(conn)
            return
        try:
            # 放回空闲队列等待复用
            self._idle.put_nowait(conn)
        except queue.Full:
            # 理论上不会发生（队列无容量上限），兜底销毁以防泄漏
            self._drop(conn)

    def _drop(self, conn):
        """销毁一条连接并把已创建计数减一。关闭失败一律忽略。"""
        try:
            conn.close()
        except Exception:
            pass
        with self._lock:
            if self._created > 0:
                self._created -= 1


# 进程内连接池单例：整个应用共用，容量来自 .env 的 MYSQL_POOL_SIZE
_pool = MySQLPool(Config.MYSQL_POOL_SIZE)

# ---------------------------------------------------------------------------
# MySQL 可用性缓存：避免每个请求都去探测
#   _mysql_available  三态：None=未知，True=可用，False=不可用
#   _last_probe       上次探测的时间戳，配合 probe_interval 控制探测频率
# ---------------------------------------------------------------------------
_state_lock = threading.Lock()
_mysql_available = None
_last_probe = 0.0


def _mark_available(value):
    """记录探测结果与探测时间（供 mysql_available 的缓存判断使用）。"""
    global _mysql_available, _last_probe
    with _state_lock:
        _mysql_available = value
        _last_probe = time.time()


def mysql_available(probe_interval=3.0):
    """探测 MySQL 是否可用（结果缓存 probe_interval 秒）。

    缓存策略（兼顾实时性与开销）：
    - 已知可用   -> 直接返回 True，零开销（不查库）。因为 MySQL 挂掉时会有
                    真实 SQL 报错，届时状态会被 _run/_mark_available 改成 False。
    - 已知不可用 -> probe_interval（默认 3 秒）内不再重复探测，直接返回 False，
                    避免页面每 3 秒轮询时把连接池打满。
    - 未知       -> 取连接执行 SELECT 1 实测。

    视图层通过 health_service 间接调用，用于展示“持久层降级”提示，
    因此视图层依然不需要 import 本模块。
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
        # 任何异常都视为不可用（连接失败、超时、池繁忙都算）
        ok = False
    finally:
        if conn is not None:
            # 探测失败时这条连接大概率已坏，按 broken=True 销毁
            _pool.release(conn, broken=not ok)

    _mark_available(ok)
    return ok


def _run(fn):
    """统一的“取连接 -> 执行 -> 归还 + 异常包装”模板。

    四个对外查询函数都通过它执行，好处：
    - 连接一定被归还（finally），不会泄漏；
    - 底层异常统一转成 MySQLUnavailable，上层只需捕获一种异常；
    - 出错时顺带把可用性状态标记为 False，让 mysql_available() 的缓存及时生效。

    异常分类：
    - MySQLUnavailable      连接阶段就失败（池繁忙/连不上）-> 标记不可用并原样抛出
    - pymysql.MySQLError    SQL 执行阶段出错（超时/断连/语法）-> 标记连接损坏、
                            标记不可用、包装成 MySQLUnavailable 后抛出
    """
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
    """查询多行，返回字典列表。

    用途：历史消息游标分页、热窗口为空的回源（最近 200 条）。
    params 用于参数化传参（%s 占位），严禁字符串拼接，防 SQL 注入。
    """

    def run(conn):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    return _run(run)


def query_one(sql, params=None):
    """查询单行，返回字典或 None。

    用途：监控面板的 SELECT COUNT(*) FROM messages（已归档总数）。
    """

    def run(conn):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    return _run(run)


def execute(sql, params=None):
    """执行单条写语句，返回受影响行数。

    用途：归档线程写入审计日志、账号 UPSERT 等单条写操作。
    """

    def run(conn):
        with conn.cursor() as cur:
            return cur.execute(sql, params)

    return _run(run)


def execute_many(sql, seq_of_params):
    """执行批量写语句，返回受影响行数。

    用途：归档线程把一批消息（默认 100 条）用 INSERT IGNORE 一次性写入 messages 表。
    批量提交比逐条提交显著减少网络往返与事务开销。
    """

    def run(conn):
        with conn.cursor() as cur:
            return cur.executemany(sql, seq_of_params)

    return _run(run)


# ---------------------------------------------------------------------------
# Redis 客户端（decode_responses=True，业务层直接拿到 str）
#
# 为什么用全局单例：
# redis-py 的客户端内部自带连接池，单例即可复用连接；多实例反而浪费连接。
#
# 关键参数：
# - decode_responses=True   读取结果自动解码为 str（否则拿到 bytes，要到处 decode）
# - socket_timeout=3        命令超时，Redis 异常时快速失败
# - socket_connect_timeout=3 建连超时
# - health_check_interval=30 空闲连接每 30 秒自动 PING，防止被服务端断开后拿到死连接
# - password=空则传 None    兼容本机无密码的 Redis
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
    """返回全局 Redis 客户端（业务层所有 Redis 操作都通过它）。"""
    return _redis_client


def redis_available():
    """探测 Redis 是否可用（用于监控面板展示实时层状态）。"""
    try:
        return bool(_redis_client.ping())
    except Exception:
        return False
