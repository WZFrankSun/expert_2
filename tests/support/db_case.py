"""真实 MySQL 测试基类：每个测试类建一个随机库并执行 V001，每个用例前清空数据表，保持隔离且不重复建库。"""
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(Path(__file__).resolve().parent)]

from db import migrate  # noqa: E402
from mysql_env import create_test_database, drop_test_database, load_config  # noqa: E402
from pricing.db.pool import ConnectParams, Pool, open_connection  # noqa: E402

_DATA_TABLES = (
    "executions", "execution_events", "workflow_control_events", "approval_executions", "pricing_tasks", "workflow_events",
    "workflow_health", "exception_notices", "exception_notice_events", "fault_facts", "fault_probe", "kafka_health",
)


class MySQLTestCase(unittest.TestCase):
    pool_size = 8

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._cfg = load_config()
        cls._db = create_test_database()
        cls.addClassCleanup(drop_test_database, cls._db)
        migrate.apply(cls._db.connect)

    def setUp(self):
        super().setUp()
        with self._db.connect() as conn, conn.cursor() as cur:
            for table in _DATA_TABLES:
                cur.execute(f"DELETE FROM {table}")
            cur.execute("UPDATE workflow_controls SET paused=0, epoch=0, actor='init', event_at=0 WHERE id=1")
            conn.commit()
        self.pool = self.new_pool()
        self.local_dir = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def params(self, **kw) -> ConnectParams:
        base = dict(host=self._cfg.host, port=self._cfg.port, user=self._cfg.user, password=self._cfg.password,
                    database=self._db.name)
        return ConnectParams(**{**base, **kw})

    def new_pool(self, size=None, **kw) -> Pool:
        params = self.params()
        pool = Pool(lambda: open_connection(params), size or self.pool_size, **kw)
        self.addCleanup(pool.close)
        return pool

    def direct(self, sql, args=None):
        """用独立连接直接读写测试库（只用于准备数据与旁路校验）。"""
        with self._db.connect() as conn, conn.cursor() as cur:
            cur.execute(sql, args)
            rows = cur.fetchall()
            conn.commit()
            return rows

    def db_env(self, **extra) -> dict:
        """服务配置用的环境变量：指向本用例的测试库与临时本地目录（不含任何真实业务库信息）。"""
        env = {
            "PRICING_MYSQL_HOST": self._cfg.host, "PRICING_MYSQL_PORT": str(self._cfg.port),
            "PRICING_MYSQL_USER": self._cfg.user, "PRICING_MYSQL_PASSWORD": self._cfg.password,
            "PRICING_MYSQL_DATABASE": self._db.name, "PRICING_LOCAL_DIR": str(self.local_dir),
            "LOG_DIR": str(self.local_dir / "logs"),
        }
        env.update(extra)
        return env

    def execution_store(self, pool=None):
        from pricing.store import ExecutionStore
        return ExecutionStore(pool or self.pool, self.local_dir)

    def env(self):
        """供 mq_fakes 使用的 (连接池, 本地目录) 组合。"""
        from mq_fakes import Env
        return Env(self.pool, self.local_dir)

    def reset_data(self):
        """同一用例内多次重置测试库数据（例如按故障场景循环）。"""
        with self._db.connect() as conn, conn.cursor() as cur:
            for table in _DATA_TABLES:
                cur.execute(f"DELETE FROM {table}")
            cur.execute("UPDATE workflow_controls SET paused=0, epoch=0, actor='init', event_at=0 WHERE id=1")
            conn.commit()
