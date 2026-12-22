"""版本化建表执行器：按序执行 db/migrations/V<数字>__<名称>.sql，并在 schema_version 记录状态。

约束：
- 只由部署账号运行；服务启动只调用 verify，不建表、不改表。
- 用 GET_LOCK 防止多个迁移进程同时执行。
- MySQL 的 DDL 会隐式提交，不能回滚：失败的脚本标记 FAILED，之后一律拒绝继续，由人工处理，不盲目重试。
- 已执行脚本的校验值（SHA-256）必须与文件一致，不允许修改已执行的脚本。
"""
import hashlib
import re
from pathlib import Path

DEFAULT_DIR = Path(__file__).resolve().parent / "migrations"
SEPARATOR = "-- @@"
_NAME = re.compile(r"^V(\d+)__.+\.sql$")


class SchemaVersionError(RuntimeError):
    """表结构版本与代码不匹配，或存在未完成、失败的迁移。"""


def _scripts(directory):
    found = {}
    for path in Path(directory).glob("V*.sql"):
        match = _NAME.fullmatch(path.name)
        if match:
            found[int(match.group(1))] = path
    if sorted(found) != list(range(1, len(found) + 1)):
        raise SchemaVersionError("迁移脚本版本号必须从 1 开始连续")
    return found


def _checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _statements(path):
    chunks = path.read_text(encoding="utf-8").split(SEPARATOR)
    return [c.strip() for c in chunks if any(l.strip() and not l.strip().startswith("--") for l in c.splitlines())]


def _read_state(cur):
    cur.execute("SELECT version, checksum, status FROM schema_version ORDER BY version")
    return {row[0]: (row[1], row[2]) for row in cur.fetchall()}


def _check_state(state, scripts):
    for version, (checksum, status) in state.items():
        if status != "SUCCEEDED":
            raise SchemaVersionError(f"版本 {version} 状态为 {status}，须人工处理后才能继续")
        if version not in scripts:
            raise SchemaVersionError(f"数据库已有版本 {version}，但代码中没有对应脚本")
        if checksum != _checksum(scripts[version]):
            raise SchemaVersionError(f"版本 {version} 的脚本在执行后被修改")


def apply(connect, directory=DEFAULT_DIR):
    """执行全部尚未执行的脚本。connect 返回指向目标库的新连接。"""
    scripts = _scripts(directory)
    conn = connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT DATABASE()")
        lock = "pricing_migrate:" + str(cur.fetchone()[0])
        cur.execute("SELECT GET_LOCK(%s, 30)", (lock,))
        if cur.fetchone()[0] != 1:
            raise SchemaVersionError("无法获得迁移锁，可能有其他迁移进程正在执行")
        try:
            cur.execute("""CREATE TABLE IF NOT EXISTS schema_version (
                version INT NOT NULL, script VARCHAR(255) NOT NULL, checksum CHAR(64) NOT NULL,
                status VARCHAR(16) NOT NULL, started_at VARCHAR(40) NOT NULL, finished_at VARCHAR(40) NULL,
                PRIMARY KEY (version)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""")
            state = _read_state(cur)
            _check_state(state, scripts)
            for version in sorted(set(scripts) - set(state)):
                path = scripts[version]
                cur.execute("INSERT INTO schema_version VALUES (%s, %s, %s, 'RUNNING', UTC_TIMESTAMP(6), NULL)",
                            (version, path.name, _checksum(path)))
                conn.commit()
                try:
                    for statement in _statements(path):
                        cur.execute(statement)
                except Exception:
                    cur.execute("UPDATE schema_version SET status='FAILED', finished_at=UTC_TIMESTAMP(6) "
                                "WHERE version=%s", (version,))
                    conn.commit()
                    raise
                cur.execute("UPDATE schema_version SET status='SUCCEEDED', finished_at=UTC_TIMESTAMP(6) "
                            "WHERE version=%s", (version,))
                conn.commit()
        finally:
            cur.execute("SELECT RELEASE_LOCK(%s)", (lock,))
    finally:
        conn.close()


def verify(conn, directory=DEFAULT_DIR):
    """服务启动时调用：版本必须与代码完全一致，否则拒绝启动。"""
    scripts = _scripts(directory)
    cur = conn.cursor()
    try:
        try:
            state = _read_state(cur)
        except Exception as exc:  # noqa: BLE001  表不存在等
            raise SchemaVersionError("无法读取 schema_version，请先运行初始化命令") from exc
        _check_state(state, scripts)
        if set(state) != set(scripts):
            raise SchemaVersionError(f"数据库版本 {max(state, default=0)} 与代码版本 {max(scripts, default=0)} 不一致")
    finally:
        cur.close()
        conn.commit()
