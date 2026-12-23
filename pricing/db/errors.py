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


class AdvisoryLockTimeout(RuntimeError):
    """获取事务级命名锁超时：同一请求编号正被其他事务处理，稍后重试即可。"""


class CommitUncertain(RuntimeError):
    """COMMIT 发出后没有得到明确结果，事务可能已提交也可能未提交；连接已丢弃，必须用新连接回读确认。"""


_LOCAL_ERRORS = (PoolTimeout, PoolClosed, DatabaseUnavailable, CommitUncertain, AdvisoryLockTimeout)


def _db_errors():
    import pymysql
    return (pymysql.MySQLError, *_LOCAL_ERRORS)


# 数据库不可用类异常的统一捕获元组（替代原 sqlite3.Error）；不含业务 RuntimeError。
DB_ERRORS = _db_errors()

_CONNECTION_CODES = {2002, 2003, 2006, 2013, 2055, 1053, 1927, 4031}
# 服务端资源或状态暂时不满足：连接数上限、磁盘空间、主备切换只读、语句被中断或超时。
_RESOURCE_CODES = {1040, 1203, 1226, 1021, 1114, 1290, 1836, 1317, 3024}
# 可自动恢复的异常类型名；故障事件只保存类型名，恢复时据此筛选（见 fault_name）。
TRANSIENT_NAMES = ("OperationalError", "InterfaceError", *(error.__name__ for error in _LOCAL_ERRORS))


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


def is_transient(exc: BaseException) -> bool:
    """可恢复的运行故障（连接、锁、超时、资源、提交不确定）：可以重试，重试时必须重新读取状态。

    约束、字段、权限等其余 MySQL 错误重试也不会成功，包括 PyMySQL 归入 OperationalError 的那些：转人工处理。
    """
    import pymysql
    if isinstance(exc, _LOCAL_ERRORS):
        return True
    if not isinstance(exc, pymysql.MySQLError):
        return False
    return classify(exc) is not Kind.OTHER or bool(exc.args) and exc.args[0] in _RESOURCE_CODES


def is_outage(exc: BaseException) -> bool:
    """是否计入数据库故障熔断。锁等待、死锁和本地连接池排队只影响当前任务，不代表数据库不可用。"""
    if isinstance(exc, (PoolTimeout, AdvisoryLockTimeout)):
        return False
    return isinstance(exc, DB_ERRORS) and classify(exc) not in (Kind.DEADLOCK, Kind.LOCK_TIMEOUT)


def fault_name(exc: BaseException) -> str:
    """故障事件中保存的异常名；与可恢复类型同名但不可重试时附上错误码，避免被自动恢复选中。"""
    name = type(exc).__name__
    if name in TRANSIENT_NAMES and not is_transient(exc):
        return f"{name}:{exc.args[0]}"
    return name
