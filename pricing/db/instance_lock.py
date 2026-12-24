"""单活实例锁：MySQL GET_LOCK（D4）。

- 使用独立长连接，不进入业务连接池，不允许任何透明重连。
- 后台线程周期检查 IS_USED_LOCK(name)=CONNECTION_ID()；检查失败、连接出错或无法确认一律视为失锁。
- 失锁后调用 on_lost 并停止；不会自行重新取锁，由上层安全停止，重启或人工处理后才可再次取锁。
- 失锁感知窗口 ≈ check_interval + net_timeout + 线程调度。
- GET_LOCK 不是分布式租约：它挡不住已经发出的外部请求，也不能在数据库主备切换或网络分区时撤回旧实例的在途操作。
"""
import hashlib
import threading
from dataclasses import replace

from .pool import ConnectParams, open_connection

MAX_LOCK_NAME = 64


class LockNotAcquired(RuntimeError):
    """锁已被其他实例持有。"""


def lock_name(database: str, service: str) -> str:
    """锁名绑定数据库与服务标识；超过 MySQL 的 64 字符上限时用确定性摘要代替。"""
    name = f"pricing:{database}:{service}"
    if len(name) <= MAX_LOCK_NAME:
        return name
    return "pricing:" + hashlib.sha256(f"{database}\0{service}".encode()).hexdigest()[:48]


class InstanceLock:
    def __init__(self, params: ConnectParams, service: str, *, check_interval=2.0, net_timeout=2.0, on_lost=None):
        self._params = replace(params, read_timeout=net_timeout, write_timeout=net_timeout, connect_timeout=net_timeout)
        self._name = lock_name(params.database, service)
        self._interval, self._on_lost = check_interval, on_lost
        self._io, self._stop = threading.Lock(), threading.Event()
        self._conn, self._alive, self._thread = None, False, None
        self.connection_id = None

    def acquire(self) -> None:
        """取锁；已被持有立即抛 LockNotAcquired（不等待）。成功后启动周期检查。"""
        if self._conn is not None:
            raise RuntimeError("该锁对象已使用过，请创建新对象")
        conn = open_connection(self._params)
        try:
            conn.autocommit(True)
            with conn.cursor() as cur:
                cur.execute("SELECT GET_LOCK(%s, 0)", (self._name,))
                if cur.fetchone()[0] != 1:
                    raise LockNotAcquired("实例锁已被其他实例持有")
                cur.execute("SELECT CONNECTION_ID()")
                self.connection_id = cur.fetchone()[0]
        except BaseException:
            conn.close()
            raise
        self._conn, self._alive = conn, True
        self._thread = threading.Thread(target=self._monitor, name="instance-lock", daemon=True)
        self._thread.start()

    def alive(self) -> bool:
        """最近一次检查仍确认持锁。"""
        return self._alive

    def _check(self) -> bool:
        try:
            with self._conn.cursor() as cur:
                cur.execute("SELECT IS_USED_LOCK(%s) = CONNECTION_ID()", (self._name,))
                return cur.fetchone()[0] == 1
        except Exception:  # noqa: BLE001  任何错误都无法确认持锁
            return False

    def _monitor(self) -> None:
        while not self._stop.wait(self._interval):
            with self._io:
                if self._stop.is_set():
                    return
                held = self._check()
                if held:
                    continue
                self._alive = False
                self._close_quietly()
            if self._on_lost:
                self._on_lost()
            return

    def _close_quietly(self):
        try:
            self._conn.close()
        except Exception:  # noqa: BLE001
            pass

    def release(self) -> None:
        """正常释放：先停止检查，再释放锁并关闭连接；不会触发 on_lost。可重复调用。"""
        self._stop.set()
        if self._conn is None:
            return
        if self._thread is not threading.current_thread():
            self._thread.join()
        with self._io:
            if self._alive:
                try:
                    with self._conn.cursor() as cur:
                        cur.execute("SELECT RELEASE_LOCK(%s)", (self._name,))
                except Exception:  # noqa: BLE001  连接已坏时锁随连接释放
                    pass
                self._close_quietly()
            self._alive = False
