"""提交结果不确定的故障注入：让指定业务方法的第 n 次 COMMIT 丢失响应。

applied=True 表示服务端已提交、只是响应丢失；applied=False 表示服务端没有提交。
按方法名而不是全局次序定位，避免工作线程与调度线程的先后影响结果。
"""
import sys
from collections import Counter
from threading import Lock

import pymysql

_PLUMBING = ("pool.py", "tx.py", "contextlib.py", "commit_faults.py")


def _caller() -> str:
    frame = sys._getframe(2)
    while frame and frame.f_code.co_filename.endswith(_PLUMBING):
        frame = frame.f_back
    return frame.f_code.co_name if frame else "?"


class CommitPlan:
    def __init__(self, where=None, nth=1, *, applied=True):
        self.where, self.nth, self.applied = where, nth, applied
        self.counts, self.fired, self._lock = Counter(), False, Lock()

    def lose(self) -> bool:
        where = _caller()
        with self._lock:
            self.counts[where] += 1
            if self.fired or where != self.where or self.counts[where] != self.nth:
                return False
            self.fired = True
            return True


class FlakyConnection:
    """只替换 commit，其余行为都转发给真实连接。"""

    def __init__(self, raw, plan):
        self._raw, self._plan = raw, plan

    def __getattr__(self, name):
        return getattr(self._raw, name)

    def commit(self):
        if not self._plan.lose():
            return self._raw.commit()
        if self._plan.applied:
            self._raw.commit()
        self._raw.close()  # 未提交时由服务端随断连回滚
        raise pymysql.err.OperationalError(2013, "Lost connection to MySQL server during query")
