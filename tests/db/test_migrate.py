"""版本化建表与初始化命令的测试，需要真实 MySQL 8.0.26 测试容器。"""
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support")]

import pymysql  # noqa: E402
from db import migrate  # noqa: E402
from mysql_env import create_test_database, drop_test_database  # noqa: E402

REAL = ROOT / "db" / "migrations"
EXEC_COLS = "client_id, request_id, fingerprint, shop, shop_code, seller_sku, marketplace, marketplace_id, status, result, occupied, retry_precheck, updated_at"


def execution(request_id, sku="SKU1", occupied=1):
    return (f"INSERT INTO executions ({EXEC_COLS}) VALUES ('c', %s, %s, 'H4-A1', %s, %s, 'UK', 'A1F83G8C2ARO7P', 'PRECHECK', '{{}}', %s, 0, 't')",
            (request_id, "f" * 64, "s" * 32, sku, occupied))


class DatabaseCase(unittest.TestCase):
    def setUp(self):
        self.db = create_test_database()
        self.addCleanup(drop_test_database, self.db)

    def connect(self):
        return self.db.connect()

    def run_sql(self, sql, args=None):
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(sql, args)
            rows = cur.fetchall()
            conn.commit()
            return rows


class MigrationRunnerTests(DatabaseCase):
    def scripts(self, tmp, **files):
        for name, body in files.items():
            Path(tmp, name.replace("_", "__", 1) + ".sql").write_text(body, encoding="utf-8")
        return Path(tmp)

    def test_apply_is_repeatable_and_records_checksum(self):
        migrate.apply(self.connect, REAL)
        migrate.apply(self.connect, REAL)
        rows = self.run_sql("SELECT version, status, CHAR_LENGTH(checksum) FROM schema_version")
        self.assertEqual(rows, ((1, "SUCCEEDED", 64),))
        with self.connect() as conn:
            migrate.verify(conn, REAL)

    def test_concurrent_apply_runs_once(self):
        errors = []

        def run():
            try:
                migrate.apply(self.connect, REAL)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
        threads = [threading.Thread(target=run) for _ in range(4)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(errors, [])
        self.assertEqual(self.run_sql("SELECT COUNT(*) FROM schema_version")[0][0], 1)

    def test_failed_script_is_not_marked_succeeded_nor_retried(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = self.scripts(tmp, V001_ok="CREATE TABLE t1 (id INT PRIMARY KEY);",
                             V002_bad="CREATE TABLE t2 (id INT PRIMARY KEY);\n-- @@\nTHIS IS NOT SQL;")
            with self.assertRaises(Exception):
                migrate.apply(self.connect, d)
            status = dict(self.run_sql("SELECT version, status FROM schema_version"))
            self.assertEqual(status, {1: "SUCCEEDED", 2: "FAILED"})
            with self.assertRaises(migrate.SchemaVersionError):
                migrate.apply(self.connect, d)
            with self.connect() as conn, self.assertRaises(migrate.SchemaVersionError):
                migrate.verify(conn, d)

    def test_changed_script_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = self.scripts(tmp, V001_ok="CREATE TABLE t1 (id INT PRIMARY KEY);")
            migrate.apply(self.connect, d)
            Path(d, "V001__ok.sql").write_text("CREATE TABLE t1 (id BIGINT PRIMARY KEY);", encoding="utf-8")
            with self.assertRaises(migrate.SchemaVersionError):
                migrate.apply(self.connect, d)

    def test_verify_rejects_missing_or_old_version(self):
        with self.connect() as conn, self.assertRaises(migrate.SchemaVersionError):
            migrate.verify(conn, REAL)
        with tempfile.TemporaryDirectory() as tmp:
            d = self.scripts(tmp, V001_ok="CREATE TABLE t1 (id INT PRIMARY KEY);")
            migrate.apply(self.connect, d)
            Path(d, "V002__more.sql").write_text("CREATE TABLE t2 (id INT PRIMARY KEY);", encoding="utf-8")
            with self.connect() as conn, self.assertRaises(migrate.SchemaVersionError):
                migrate.verify(conn, d)


class SchemaTests(DatabaseCase):
    def setUp(self):
        super().setUp()
        migrate.apply(self.connect, REAL)

    def insert(self, sql_args):
        self.run_sql(*sql_args)

    def test_all_tables_exist(self):
        names = {r[0] for r in self.run_sql("SHOW TABLES")}
        self.assertTrue({"executions", "execution_events", "approval_executions", "pricing_tasks",
                         "workflow_events", "workflow_health", "workflow_controls", "workflow_control_events", "exception_notices",
                         "exception_notice_events", "fault_facts", "fault_probe", "kafka_health",
                         "schema_version"} <= names)

    def test_active_target_allows_only_one_occupied_listing(self):
        self.insert(execution("r1"))
        with self.assertRaises(pymysql.err.IntegrityError) as ctx:
            self.insert(execution("r2"))
        self.assertEqual(ctx.exception.args[0], 1062)
        self.insert(execution("r3", occupied=0))
        self.insert(execution("r4", occupied=0))
        self.insert(execution("r5", sku="OTHER"))

    def test_identifiers_keep_case_and_trailing_space(self):
        for i, sku in enumerate(["abc", "ABC", "abc "]):
            self.insert(execution(f"r{i}", sku=sku))
        self.assertEqual(self.run_sql("SELECT COUNT(*) FROM executions")[0][0], 3)

    def test_only_one_pending_approval_per_listing(self):
        sql = ("INSERT INTO approval_executions (client_id, request_id, approval_id, shop_code, marketplace_id, "
               "seller_sku, fingerprint, stage, pending, consumption, evidence, updated_at) "
               "VALUES ('c', %s, 'A1', %s, 'M', 'SKU', %s, 'PRECHECK', %s, 'LOCKED', 'CLAIM', 't')")
        self.run_sql(sql, ("r1", "s" * 32, "f" * 64, 1))
        with self.assertRaises(pymysql.err.IntegrityError):
            self.run_sql(sql, ("r2", "s" * 32, "f" * 64, 1))
        self.run_sql(sql, ("r3", "s" * 32, "f" * 64, 0))

    def test_boolean_columns_are_checked(self):
        with self.assertRaises(pymysql.err.OperationalError):
            self.insert(execution("r1", occupied=2))

    def test_stage_generated_column(self):
        self.run_sql("INSERT INTO pricing_tasks (client_id, request_id, task) VALUES ('c','r1','{}')")
        self.assertEqual(self.run_sql("SELECT stage FROM pricing_tasks")[0][0], "PRECHECK")
        self.run_sql("UPDATE pricing_tasks SET verification_deadline=1.5")
        self.assertEqual(self.run_sql("SELECT stage FROM pricing_tasks")[0][0], "VERIFY")
        self.run_sql("UPDATE pricing_tasks SET delivery_status='PENDING'")
        self.assertEqual(self.run_sql("SELECT stage FROM pricing_tasks")[0][0], "DELIVERY")

    def test_claim_trigger_invalidates_stale_claim(self):
        self.run_sql("INSERT INTO pricing_tasks (client_id, request_id, task, claim_token, version) "
                     "VALUES ('c','r1','{}','t' , 5)")
        # 与租约无关的列更新不影响租约
        self.run_sql("UPDATE pricing_tasks SET submission_attempts=1")
        self.assertEqual(self.run_sql("SELECT version, claim_token FROM pricing_tasks"), ((5, "t"),))
        # 影响调度的列变化且未自行推进 version：失效租约
        self.run_sql("UPDATE pricing_tasks SET next_attempt_at=10")
        self.assertEqual(self.run_sql("SELECT version, claim_token FROM pricing_tasks"), ((6, None),))
        # 持有租约的调用方自行推进 version：不重复推进
        self.run_sql("UPDATE pricing_tasks SET claim_token='u', version=7")
        self.run_sql("UPDATE pricing_tasks SET next_attempt_at=11, version=version+1")
        self.assertEqual(self.run_sql("SELECT version, claim_token FROM pricing_tasks"), ((8, "u"),))

    def test_workflow_controls_is_single_row(self):
        self.assertEqual(self.run_sql("SELECT id, paused, epoch FROM workflow_controls"), ((1, 0, 0),))
        with self.assertRaises(pymysql.err.OperationalError):
            self.run_sql("INSERT INTO workflow_controls (id, paused, epoch, actor, event_at) VALUES (2,0,0,'x',0)")


if __name__ == "__main__":
    unittest.main()
