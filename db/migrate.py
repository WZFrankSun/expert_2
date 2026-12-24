"""版本化建表执行器：按序执行 db/migrations/V<数字>__<名称>.sql，并在 schema_version 记录状态。

约束：
- 只由部署账号运行；服务启动只调用 verify，不建表、不改表。
- 用 GET_LOCK 防止多个迁移进程同时执行。
- MySQL 的 DDL 会隐式提交，不能回滚：失败的脚本标记 FAILED，之后一律拒绝继续，由人工处理，不盲目重试。
- 已执行脚本的校验值（SHA-256）必须与文件一致，不允许修改已执行的脚本。

命令：python -m db.migrate apply 建表或升级；python -m db.migrate verify 只核对版本。
连接信息读取 PRICING_MYSQL_*，apply 请使用有建表权限的部署账号。
"""
import argparse
import hashlib
import os
import re
import sys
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
    # 统一换行后再计算：Windows 检出为 CRLF、容器内为 LF，不应被当成脚本被修改。
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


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


def _check_trigger_permission(cur):
    """建表脚本含触发器。条件不满足时在改动任何表之前拒绝，避免 DDL 执行到一半失败、需要人工清理。"""
    cur.execute("SELECT @@log_bin, @@log_bin_trust_function_creators")
    if tuple(cur.fetchone()) != (1, 0):
        return
    cur.execute("SHOW GRANTS")
    if not any(re.search(r"\bSUPER\b|ALL PRIVILEGES ON \*\.\*", row[0]) for row in cur.fetchall()):
        raise SchemaVersionError("服务器开启了 binlog，建触发器需要管理员先设置 log_bin_trust_function_creators=1，"
                                 "或改用有 SUPER 权限的账号")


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
            pending = sorted(set(scripts) - set(state))
            if pending:
                _check_trigger_permission(cur)
            for version in pending:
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


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m db.migrate", description="Create or check the pricing schema")
    parser.add_argument("action", choices=("apply", "verify"))
    action = parser.parse_args(argv).action
    from mcp_server.settings import load_mysql
    from pricing.db.errors import DB_ERRORS
    from pricing.db.pool import open_connection

    try:
        params, _ = load_mysql(os.environ)
        if action == "apply":
            apply(lambda: open_connection(params))
        conn = open_connection(params)
        try:
            verify(conn)
        finally:
            conn.close()
    except (SchemaVersionError, ValueError) as exc:
        print(f"{action} failed: {exc}", file=sys.stderr)
        return 1
    except DB_ERRORS as exc:
        # 只输出异常类型和错误码，不输出可能含账号信息的原文。
        cause = exc.__cause__ or exc
        code = cause.args[0] if cause.args and isinstance(cause.args[0], int) else "-"
        print(f"{action} failed: {type(exc).__name__} code={code}", file=sys.stderr)
        return 1
    print(f"{action} succeeded: database={params.database} version={max(_scripts(DEFAULT_DIR), default=0)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
