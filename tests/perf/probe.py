"""性能探针：包装真实连接，记录每个事务和语句的耗时、连接等待与数据库错误；不改变业务行为。"""
import ctypes
import os
import sys
import threading
import time
from collections import Counter, defaultdict

from pricing.db.errors import classify
from pricing.db.pool import Pool, open_connection

_PLUMBING = ("pool.py", "tx.py", "contextlib.py", "probe.py")


def _caller() -> str:
    frame = sys._getframe(2)
    while frame and frame.f_code.co_filename.endswith(_PLUMBING):
        frame = frame.f_back
    return frame.f_code.co_name if frame else "?"


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        with self.lock:
            self.tx, self.sql, self.commit = defaultdict(list), [], []
            self.wait, self.errors, self.statements = [], Counter(), 0

    def add(self, series, value):
        with self.lock:
            series.append(value)

    def error(self, exc):
        with self.lock:
            self.errors[str(classify(exc))] += 1


def summary(values) -> dict:
    """毫秒统计。"""
    if not values:
        return {"n": 0}
    ordered = sorted(values)
    at = lambda q: round(ordered[min(len(ordered) - 1, int(len(ordered) * q))] * 1000, 2)  # noqa: E731
    return {"n": len(ordered), "p50": at(0.5), "p95": at(0.95), "p99": at(0.99), "max": round(ordered[-1] * 1000, 2)}


class _Cursor:
    def __init__(self, raw, metrics):
        self._raw, self._metrics = raw, metrics

    def __getattr__(self, name):
        return getattr(self._raw, name)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._raw.close()

    def execute(self, sql, params=None):
        started = time.perf_counter()
        try:
            return self._raw.execute(sql, params)
        except Exception as exc:
            self._metrics.error(exc)
            raise
        finally:
            self._metrics.add(self._metrics.sql, time.perf_counter() - started)


class _Connection:
    def __init__(self, raw, metrics):
        self._raw, self._metrics, self._began = raw, metrics, None

    def __getattr__(self, name):
        return getattr(self._raw, name)

    def cursor(self):
        return _Cursor(self._raw.cursor(), self._metrics)

    def begin(self):
        self._began, self._name = time.perf_counter(), _caller()
        self._raw.begin()

    def _end(self, finish):
        started = time.perf_counter()
        try:
            finish()
        except Exception as exc:
            self._metrics.error(exc)
            raise
        finally:
            now = time.perf_counter()
            if self._began is not None:
                with self._metrics.lock:
                    self._metrics.commit.append(now - started)
                    self._metrics.tx[self._name].append(now - self._began)
                self._began = None

    def commit(self):
        self._end(self._raw.commit)

    def rollback(self):
        self._end(self._raw.rollback)


class MeasuredPool(Pool):
    def __init__(self, params, size, metrics):
        super().__init__(lambda: _Connection(open_connection(params), metrics), size)
        self.metrics = metrics
        self.broken = 0  # 因出错或失效而丢弃的连接；discarded 还包含空闲超过 max_idle 的正常回收

    def discard(self, conn):
        self.broken += 1
        super().discard(conn)

    def _alive(self, conn):
        alive = super()._alive(conn)
        self.broken += not alive
        return alive

    def acquire(self, timeout=None):
        started = time.perf_counter()
        try:
            return super().acquire(timeout)
        except Exception as exc:
            with self.metrics.lock:
                self.metrics.errors[type(exc).__name__] += 1
            raise
        finally:
            self.metrics.add(self.metrics.wait, time.perf_counter() - started)


def resident_mb() -> float:
    """当前进程常驻内存（MB）。"""
    if os.name != "nt":
        with open("/proc/self/statm", encoding="ascii") as stream:
            return round(int(stream.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 2**20, 1)

    class Counters(ctypes.Structure):
        _fields_ = [("cb", ctypes.c_ulong), ("faults", ctypes.c_ulong), *(
            (name, ctypes.c_size_t) for name in ("peak", "working", "a", "b", "c", "d", "page", "peak_page"))]
    data = Counters(cb=ctypes.sizeof(Counters))
    kernel = ctypes.WinDLL("kernel32")
    kernel.GetCurrentProcess.restype = ctypes.c_void_p
    kernel.K32GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
    kernel.K32GetProcessMemoryInfo(kernel.GetCurrentProcess(), ctypes.byref(data), data.cb)
    return round(data.working / 2**20, 1)
