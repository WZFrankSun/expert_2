"""有界连接池与显式事务（D12、D13、D5）。

原则：
- 固定连接数上限，借出有等待上限；超时抛 PoolTimeout，不无限等待也不无限创建。
- 同一连接同一时刻只被一个调用方持有；借出前 ping(reconnect=False) 做健康检查。
- 不做任何透明重连或 SQL 重放：连接出错一律丢弃，不再放回池中。
- 未结束的事务不得归还；COMMIT 结果不确定的连接必须丢弃。
"""
import threading
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field

from .errors import AdvisoryLockTimeout, CommitUncertain, DatabaseUnavailable, PoolClosed, PoolTimeout

STRICT_SQL_MODE = ("STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,"
                   "ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION")
ADVISORY_TIMEOUT = 10  # 等待事务级命名锁的上限（秒）
# 命名锁最长 64 字符且整台服务器共用：对“库名 + 请求编号”取摘要，既不超长，也不会与同服务器的其他库互相阻塞。
ADVISORY_NAME = "SHA2(CONCAT(DATABASE(), '|', %s), 256)"


@dataclass(frozen=True)
class ConnectParams:
    host: str
    port: int
    user: str
    password: str = field(repr=False)
    database: str
    connect_timeout: float = 5
    read_timeout: float = 30
    write_timeout: float = 30
    lock_wait_timeout: int = 10
    ssl_disabled: bool = False   # 仅用于需要检查明文报文的故障注入测试；默认由服务端能力协商 TLS


def open_connection(params: ConnectParams):
    """建立一条已完成会话初始化的连接：READ COMMITTED、autocommit=0、严格模式、UTC、匹配行数语义。"""
    import pymysql
    from pymysql.constants import CLIENT
    try:
        raw = pymysql.connect(
            host=params.host, port=params.port, user=params.user, password=params.password,
            database=params.database, charset="utf8mb4", autocommit=False, client_flag=CLIENT.FOUND_ROWS,
            connect_timeout=params.connect_timeout, read_timeout=params.read_timeout,
            write_timeout=params.write_timeout, ssl_disabled=params.ssl_disabled)
    except Exception as exc:
        raise DatabaseUnavailable(str(exc)) from exc
    try:
        with raw.cursor() as cur:
            cur.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cur.execute("SET SESSION sql_mode=%s", (STRICT_SQL_MODE,))
            cur.execute("SET SESSION time_zone='+00:00'")
            cur.execute("SET SESSION innodb_lock_wait_timeout=%s", (params.lock_wait_timeout,))
        raw.commit()
    except Exception as exc:
        raw.close()
        raise DatabaseUnavailable(str(exc)) from exc
    return raw


class Conn:
    """池内连接的包装，记录是否处于事务中。业务代码只通过 transaction() 使用。"""

    def __init__(self, raw):
        self.raw, self.in_transaction, self.idle_since = raw, False, time.monotonic()

    def cursor(self):
        return self.raw.cursor()

    def close(self):
        try:
            self.raw.close()
        except Exception:  # noqa: BLE001  连接已坏时关闭失败无需处理
            pass


class Pool:
    def __init__(self, connect, size, *, acquire_timeout=5.0, max_idle=300.0):
        if size < 1:
            raise ValueError("size must be >= 1")
        self._connect, self._acquire_timeout, self._max_idle = connect, acquire_timeout, max_idle
        self._slots = threading.BoundedSemaphore(size)
        self._idle, self._lock, self._closed = deque(), threading.Lock(), False
        self.created = self.discarded = 0

    def acquire(self, timeout=None) -> Conn:
        if self._closed:
            raise PoolClosed("连接池已关闭")
        if not self._slots.acquire(timeout=self._acquire_timeout if timeout is None else timeout):
            raise PoolTimeout("等待连接池空闲连接超时")
        try:
            while True:
                with self._lock:
                    conn = self._idle.pop() if self._idle else None
                if conn is None:
                    break
                if time.monotonic() - conn.idle_since <= self._max_idle and self._alive(conn):
                    return conn
                self._drop(conn)
            conn = Conn(self._connect())
            with self._lock:
                self.created += 1
            return conn
        except BaseException:
            self._slots.release()
            raise

    @staticmethod
    def _alive(conn) -> bool:
        try:
            conn.raw.ping(reconnect=False)
            return True
        except Exception:  # noqa: BLE001
            return False

    def _drop(self, conn):
        conn.close()
        with self._lock:
            self.discarded += 1

    def release(self, conn: Conn) -> None:
        """归还连接；仍在事务中或连接池已关闭时丢弃，不放回池中。"""
        if conn.in_transaction or self._closed:
            self._drop(conn)
        else:
            conn.idle_since = time.monotonic()
            with self._lock:
                self._idle.append(conn)
        self._slots.release()

    def discard(self, conn: Conn) -> None:
        """明确丢弃一条连接（出错或结果不确定），不会重新进入池中。"""
        self._drop(conn)
        self._slots.release()

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        self._closed = True
        with self._lock:
            idle, self._idle = list(self._idle), deque()
        for conn in idle:
            self._drop(conn)


@contextmanager
def transaction(pool: Pool, timeout=None, *, advisory=None):
    """显式事务：BEGIN，正常退出 COMMIT，异常 ROLLBACK。

    COMMIT 失败抛 CommitUncertain（连接丢弃，调用方必须用新连接回读确认）；
    ROLLBACK 失败则丢弃连接。不做任何自动重试。
    advisory 给出名称时，BEGIN 后持有同名 GET_LOCK（用于串行化同一请求编号的跨入口写入），
    提交或回滚完成后才释放；释放失败则丢弃连接，保证带锁连接不会回到池中。
    """
    conn = pool.acquire(timeout)
    try:
        conn.raw.begin()
        conn.in_transaction = True
        if advisory is not None:
            with conn.raw.cursor() as cur:
                cur.execute(f"SELECT GET_LOCK({ADVISORY_NAME}, %s)", (advisory, ADVISORY_TIMEOUT))
                if cur.fetchone()[0] != 1:
                    raise AdvisoryLockTimeout(f"无法获得命名锁 {advisory}")
    except BaseException:
        pool.discard(conn)
        raise

    def finish():
        """事务结束后释放命名锁并归还连接；任何一步失败都丢弃连接。"""
        conn.in_transaction = False
        try:
            if advisory is not None:
                with conn.raw.cursor() as cur:
                    cur.execute(f"SELECT RELEASE_LOCK({ADVISORY_NAME})", (advisory,))
                conn.raw.commit()
            pool.release(conn)
        except Exception:  # noqa: BLE001
            pool.discard(conn)

    try:
        yield conn
    except BaseException:
        try:
            conn.raw.rollback()
        except Exception:  # noqa: BLE001
            pool.discard(conn)
        else:
            finish()
        raise
    try:
        conn.raw.commit()
    except BaseException as exc:
        pool.discard(conn)
        raise CommitUncertain("COMMIT 结果不确定，需用新连接回读确认") from exc
    finish()


def make_pool(params: ConnectParams, size: int, **kw) -> Pool:
    """按连接参数创建业务连接池（实例锁使用独立连接，不从这里取）。"""
    return Pool(lambda: open_connection(params), size, **kw)
