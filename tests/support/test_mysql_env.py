"""测试库保护夹具的单元测试；其中带 integration 的用例需要真实 MySQL 8.0.26 测试容器。"""
import os
import tempfile
import unittest
from pathlib import Path

import mysql_env
from mysql_env import (
    TestDatabaseConfigError, UnsafeTestServer, check_server, create_test_database,
    drop_test_database, load_config,
)

GOOD = {
    "PRICING_TEST_MYSQL_HOST": "127.0.0.1", "PRICING_TEST_MYSQL_PORT": "3307",
    "PRICING_TEST_MYSQL_USER": "pricing_test", "PRICING_TEST_MYSQL_PASSWORD": "secret-value",
}


class FakeCursor:
    def __init__(self, conn):
        self.conn, self.rows = conn, []

    def execute(self, sql, args=None):
        self.conn.executed.append(sql)
        self.rows = self.conn.responses.get(sql, [])

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def close(self):
        pass


class FakeConn:
    def __init__(self, responses=None):
        self.responses, self.executed = responses or {}, []

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass

    def commit(self):
        pass


def safe_responses(version="8.0.26", user="pricing_test@%", databases=("information_schema",)):
    return {
        "SELECT CURRENT_USER()": [(user,)], "SELECT @@version": [(version,)],
        "SHOW DATABASES": [(d,) for d in databases],
    }


class ConfigTests(unittest.TestCase):
    def test_missing_variables_rejected(self):
        for key in GOOD:
            env = {k: v for k, v in GOOD.items() if k != key}
            with self.subTest(key=key), self.assertRaises(TestDatabaseConfigError):
                load_config(env, env_file=None)

    def test_refuses_non_local_host(self):
        with self.assertRaises(TestDatabaseConfigError):
            load_config({**GOOD, "PRICING_TEST_MYSQL_HOST": "10.1.2.3"}, env_file=None)

    def test_refuses_business_connection_config(self):
        business = {"PRICING_MYSQL_HOST": "127.0.0.1", "PRICING_MYSQL_PORT": "3307"}
        with self.assertRaises(TestDatabaseConfigError):
            load_config({**GOOD, **business}, env_file=None)

    def test_refuses_non_test_account(self):
        with self.assertRaises(TestDatabaseConfigError):
            load_config({**GOOD, "PRICING_TEST_MYSQL_USER": "root"}, env_file=None)

    def test_repr_hides_password(self):
        self.assertNotIn("secret-value", repr(load_config(GOOD, env_file=None)))

    def test_env_file_is_used_and_environment_wins(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, ".env.mysql")
            path.write_text("# comment\nPRICING_TEST_MYSQL_PORT=3308\n"
                            + "".join(f"{k}={v}\n" for k, v in GOOD.items() if k != "PRICING_TEST_MYSQL_PORT"),
                            encoding="utf-8")
            self.assertEqual(load_config({}, env_file=path).port, 3308)
            self.assertEqual(load_config({"PRICING_TEST_MYSQL_PORT": "3307"}, env_file=path).port, 3307)


class ServerCheckTests(unittest.TestCase):
    config = load_config(GOOD, env_file=None)

    def test_accepts_expected_server(self):
        check_server(FakeConn(safe_responses()), self.config)

    def test_refuses_wrong_version(self):
        with self.assertRaises(UnsafeTestServer):
            check_server(FakeConn(safe_responses(version="8.0.36")), self.config)

    def test_refuses_wrong_account(self):
        with self.assertRaises(UnsafeTestServer):
            check_server(FakeConn(safe_responses(user="root@localhost")), self.config)

    def test_refuses_overprivileged_account(self):
        with self.assertRaises(UnsafeTestServer):
            check_server(FakeConn(safe_responses(databases=("information_schema", "mysql", "business"))), self.config)

    def test_accepts_other_test_databases(self):
        check_server(FakeConn(safe_responses(databases=("information_schema", "pricing_test_" + "0" * 16))), self.config)


class DropGuardTests(unittest.TestCase):
    config = load_config(GOOD, env_file=None)

    def test_refuses_unregistered_database_drop(self):
        conn = FakeConn(safe_responses())
        db = mysql_env.TestDatabase("pricing_test_" + "a" * 16, self.config, lambda: conn)
        with self.assertRaises(UnsafeTestServer):
            drop_test_database(db)
        self.assertFalse([s for s in conn.executed if s.startswith("DROP")])

    def test_refuses_registered_but_malformed_name(self):
        conn = FakeConn(safe_responses())
        db = mysql_env.TestDatabase("pricing_test_x`; DROP DATABASE mysql; --", self.config, lambda: conn)
        mysql_env._CREATED.add(db.name)
        try:
            with self.assertRaises(UnsafeTestServer):
                drop_test_database(db)
        finally:
            mysql_env._CREATED.discard(db.name)
        self.assertFalse([s for s in conn.executed if s.startswith("DROP")])

    def test_create_registers_then_drop_runs_once(self):
        conn = FakeConn(safe_responses())
        db = create_test_database(self.config, connect=lambda: conn)
        self.assertRegex(db.name, r"^pricing_test_[0-9a-f]{16}$")
        drop_test_database(db)
        self.assertEqual([s for s in conn.executed if s.startswith("DROP")], [f"DROP DATABASE `{db.name}`"])
        with self.assertRaises(UnsafeTestServer):
            drop_test_database(db)


@unittest.skipUnless(os.environ.get("PRICING_TEST_MYSQL_USER") or Path(".env.mysql").exists(),
                     "需要真实 MySQL 测试容器（integration）")
class IntegrationTests(unittest.TestCase):
    def test_create_use_and_drop_real_database(self):
        db = create_test_database()
        try:
            with db.connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT DATABASE()")
                self.assertEqual(cur.fetchone()[0], db.name)
        finally:
            drop_test_database(db)
        with mysql_env.admin_connect(load_config()) as conn, conn.cursor() as cur:
            cur.execute("SHOW DATABASES")
            self.assertNotIn(db.name, [r[0] for r in cur.fetchall()])


if __name__ == "__main__":
    unittest.main()
