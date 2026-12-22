"""事务内的薄适配对象：让现有 db.execute(sql, params) 写法在 PyMySQL 上继续可用。

- SQL 一律使用 %s 占位符并手写 MySQL 方言；这里不做任何 ? 转换，也不做多数据库兼容。
- 行对象既能按列名也能按下标访问，可迭代解包，可 dict(row)。
- 只在 pricing.db.pool.transaction 管理的事务内使用，不自行提交或回滚。
"""
import time
from contextlib import contextmanager

from .errors import Kind, classify
from .pool import transaction


class Row(tuple):
    """按下标和列名都能访问的行。"""

    def __new__(cls, index, values):
        row = tuple.__new__(cls, values)
        row._index = index
        return row

    def __getitem__(self, key):
        if isinstance(key, str):
            return tuple.__getitem__(self, self._index[key])
        return tuple.__getitem__(self, key)

    def keys(self):
        return list(self._index)


class Result:
    """一次 execute 的结果：rowcount 为匹配行数（连接已开启 FOUND_ROWS）。"""

    def __init__(self, cursor):
        self._cursor = cursor
        self.rowcount, self.lastrowid = cursor.rowcount, cursor.lastrowid
        names = [column[0] for column in cursor.description or ()]
        self._index = {name: i for i, name in enumerate(names)}

    def _wrap(self, values):
        return Row(self._index, values)

    def fetchone(self):
        values = self._cursor.fetchone()
        return None if values is None else self._wrap(values)

    def fetchall(self):
        return [self._wrap(values) for values in self._cursor.fetchall()]

    def __iter__(self):
        return iter(self.fetchall())


class Tx:
    in_transaction = True

    def __init__(self, conn):
        self._conn, self._cursors = conn, []

    def execute(self, sql, params=()) -> Result:
        cursor = self._conn.cursor()
        self._cursors.append(cursor)
        cursor.execute(sql, params)
        return Result(cursor)

    def executemany(self, sql, rows) -> int:
        cursor = self._conn.cursor()
        self._cursors.append(cursor)
        return cursor.executemany(sql, rows)

    def close(self):
        for cursor in self._cursors:
            try:
                cursor.close()
            except Exception:  # noqa: BLE001
                pass


@contextmanager
def tx(pool, *, request_lock=None, timeout=None):
    """显式事务，yield Tx。request_lock 给出请求编号时，在事务内持有同名 GET_LOCK，直到提交或回滚之后才释放。"""
    with transaction(pool, timeout, advisory=None if request_lock is None else f"pricing_req:{request_lock}") as conn:
        t = Tx(conn)
        try:
            yield t
        finally:
            t.close()


def retry_on_deadlock(operation, *, attempts=3, total_seconds=5.0, backoff=0.05):
    """仅用于纯数据库、尚未提交的事务：死锁时整体重新执行（operation 自己开事务并重新读取数据）。

    次数与总时长双重有界；锁等待超时、连接丢失、提交不确定一律不在这里重试。
    """
    deadline = time.monotonic() + total_seconds
    for attempt in range(1, attempts + 1):
        try:
            return operation()
        except Exception as exc:  # noqa: BLE001
            if classify(exc) is not Kind.DEADLOCK or attempt == attempts or time.monotonic() >= deadline:
                raise
            time.sleep(backoff * attempt)
