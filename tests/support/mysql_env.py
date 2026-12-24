"""集成测试用的 MySQL 测试库夹具，带多重保护。

保护项（缺一不可）：
1. 专用测试连接配置：只读 PRICING_TEST_MYSQL_*，且不得与业务连接配置（PRICING_MYSQL_HOST/PORT）指向同一服务。
2. 只允许本机地址，账号必须以 pricing_test 开头。
3. 连接后核对：服务端版本为 8.0.26、当前账号与配置一致、账号只能看到 pricing_test_ 前缀的库（权限过大则拒绝）。
4. 库名带随机后缀；前缀只是辅助检查，删除必须同时满足“本次运行创建并登记”和“名称完全匹配固定格式”。
"""
import os
import re
import secrets
from dataclasses import dataclass, field
from pathlib import Path

EXPECTED_VERSION = "8.0.26"
LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
NAME_PATTERN = re.compile(r"^pricing_test_[0-9a-f]{16}$")
DEFAULT_ENV_FILE = Path(__file__).resolve().parents[2] / ".env.mysql"
_CREATED: set[str] = set()


class TestDatabaseConfigError(RuntimeError):
    """测试库连接配置缺失或不安全。"""
    __test__ = False


class UnsafeTestServer(RuntimeError):
    """连接到的服务或操作目标不满足测试库保护条件。"""
    __test__ = False


@dataclass(frozen=True)
class TestMySQLConfig:
    __test__ = False
    host: str
    port: int
    user: str
    password: str = field(repr=False)


def _read_env_file(path):
    values = {}
    if path and Path(path).is_file():
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip()
    return values


def load_config(environ=None, *, env_file=DEFAULT_ENV_FILE) -> TestMySQLConfig:
    """读取测试连接配置；环境变量优先于 .env.mysql，密码不进入 repr。"""
    env = {**_read_env_file(env_file), **(os.environ if environ is None else environ)}
    missing = [k for k in ("HOST", "PORT", "USER", "PASSWORD") if not env.get(f"PRICING_TEST_MYSQL_{k}")]
    if missing:
        raise TestDatabaseConfigError("缺少测试库配置：" + ", ".join(f"PRICING_TEST_MYSQL_{k}" for k in missing))
    host, user = env["PRICING_TEST_MYSQL_HOST"], env["PRICING_TEST_MYSQL_USER"]
    try:
        port = int(env["PRICING_TEST_MYSQL_PORT"])
    except ValueError:
        raise TestDatabaseConfigError("PRICING_TEST_MYSQL_PORT 必须是整数") from None
    if host not in LOCAL_HOSTS:
        raise TestDatabaseConfigError("测试库只允许连接本机地址")
    if not user.startswith("pricing_test"):
        raise TestDatabaseConfigError("测试库账号必须以 pricing_test 开头")
    if env.get("PRICING_MYSQL_HOST"):
        business = (env["PRICING_MYSQL_HOST"], int(env.get("PRICING_MYSQL_PORT") or 3306))
        if business == (host, port):
            raise TestDatabaseConfigError("测试连接与业务连接指向同一服务，拒绝使用")
    return TestMySQLConfig(host, port, user, env["PRICING_TEST_MYSQL_PASSWORD"])


def admin_connect(config: TestMySQLConfig):
    """连接服务但不指定库，仅用于建库、删库和保护核对。"""
    import pymysql
    return pymysql.connect(host=config.host, port=config.port, user=config.user, password=config.password,
                           charset="utf8mb4", autocommit=True, connect_timeout=5)


def _one(conn, sql):
    cur = conn.cursor()
    try:
        cur.execute(sql)
        return cur.fetchone()[0]
    finally:
        cur.close()


def check_server(conn, config: TestMySQLConfig) -> None:
    """核对服务端版本、当前账号与账号可见库，任一不符则拒绝。"""
    version = str(_one(conn, "SELECT @@version")).split("-")[0]
    if version != EXPECTED_VERSION:
        raise UnsafeTestServer(f"服务端版本 {version} 不是 {EXPECTED_VERSION}")
    if str(_one(conn, "SELECT CURRENT_USER()")).split("@")[0] != config.user:
        raise UnsafeTestServer("当前登录账号与测试配置不一致")
    cur = conn.cursor()
    try:
        cur.execute("SHOW DATABASES")
        visible = [row[0] for row in cur.fetchall()]
    finally:
        cur.close()
    extra = [d for d in visible if d != "information_schema" and not d.startswith("pricing_test_")]
    if extra:
        raise UnsafeTestServer("测试账号权限过大，可看到非测试库")


@dataclass
class TestDatabase:
    __test__ = False
    name: str
    config: TestMySQLConfig
    server_connect: object

    def connect(self):
        """连接到本次创建的测试库。"""
        import pymysql
        return pymysql.connect(host=self.config.host, port=self.config.port, user=self.config.user,
                               password=self.config.password, database=self.name, charset="utf8mb4",
                               autocommit=False, connect_timeout=5)


def create_test_database(config=None, connect=None) -> TestDatabase:
    """创建随机名称的测试库并登记；登记先于建库，保证中途失败也能被清理。"""
    config = config or load_config()
    connect = connect or (lambda: admin_connect(config))
    conn = connect()
    try:
        check_server(conn, config)
        name = "pricing_test_" + secrets.token_hex(8)
        _CREATED.add(name)
        cur = conn.cursor()
        try:
            cur.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin")
        except Exception:
            _CREATED.discard(name)
            raise
        finally:
            cur.close()
    finally:
        conn.close()
    return TestDatabase(name, config, connect)


def drop_test_database(db: TestDatabase) -> None:
    """只删除本次运行创建并登记、且名称格式完全匹配的库。"""
    if db.name not in _CREATED:
        raise UnsafeTestServer("拒绝删除：该库不是本次测试运行创建的")
    if not NAME_PATTERN.fullmatch(db.name):
        raise UnsafeTestServer("拒绝删除：库名格式不合法")
    conn = db.server_connect()
    try:
        check_server(conn, db.config)
        cur = conn.cursor()
        try:
            cur.execute(f"DROP DATABASE `{db.name}`")
        finally:
            cur.close()
    finally:
        conn.close()
    _CREATED.discard(db.name)
