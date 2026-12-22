"""数据库异常分类（D5）：区分死锁、锁等待超时、连接丢失、提交结果不确定和本地连接池资源竞争。"""
from enum import StrEnum


class Kind(StrEnum):
    DEADLOCK = "deadlock"
    LOCK_TIMEOUT = "lock_timeout"
    CONNECTION_LOST = "connection_lost"
    OTHER = "other"


class PoolTimeout(RuntimeError):
    """等待连接池空闲连接超时。这是本地资源竞争，不代表数据库不可用。"""


class PoolClosed(RuntimeError):
    """连接池已关闭。"""


class DatabaseUnavailable(RuntimeError):
    """无法建立数据库连接。"""


class CommitUncertain(RuntimeError):
    """COMMIT 发出后没有得到明确结果，事务可能已提交也可能未提交；连接已丢弃，必须用新连接回读确认。"""


_CONNECTION_CODES = {2002, 2003, 2006, 2013, 2055, 1053, 1927, 4031}


def classify(exc: BaseException) -> Kind:
    """根据 MySQL 错误码和异常类型分类；无法识别的归为 OTHER。"""
    import pymysql
    code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else None
    if code == 1213:
        return Kind.DEADLOCK
    if code == 1205:
        return Kind.LOCK_TIMEOUT
    if code in _CONNECTION_CODES or isinstance(exc, (ConnectionError, TimeoutError, pymysql.err.InterfaceError)):
        return Kind.CONNECTION_LOST
    if isinstance(exc, pymysql.err.OperationalError) and code in (None, 0):
        return Kind.CONNECTION_LOST
    return Kind.OTHER
