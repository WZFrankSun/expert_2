"""Tx 适配对象、命名锁与死锁重试辅助的测试，需要真实 MySQL 8.0.26 测试容器。"""
import sys
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support")]

import pymysql  # noqa: E402
from mysql_env import create_test_database, drop_test_database, load_config  # noqa: E402
from pricing.db.errors import Kind  # noqa: E402
from pricing.db.pool import AdvisoryLockTimeout, ConnectParams, Pool, open_connection  # noqa: E402
from pricing.db.tx import retry_on_deadlock, tx  # noqa: E402


class TxCase(unittest.TestCase):
    def setUp(self):
        cfg = load_config()
        self.db = create_test_database()
        self.addCleanup(drop_test_database, self.db)
        with self.db.connect() as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE c (id INT PRIMARY KEY, n INT, s VARCHAR(8))")
            cur.execute("INSERT INTO c VALUES (1, 0, 'a'), (2, 5, NULL)")
            conn.commit()
        params = ConnectParams(host=cfg.host, port=cfg.port, user=cfg.user, password=cfg.password, database=self.db.name)
        self.pool = Pool(lambda: open_connection(params), 4, acquire_timeout=2)
        self.addCleanup(self.pool.close)


class RowAndResultTests(TxCase):
    def test_row_supports_name_index_unpack_and_dict(self):
        with tx(self.pool) as t:
            row = t.execute("SELECT id, n, s FROM c WHERE id=%s", (1,)).fetchone()
            self.assertEqual((row["id"], row[1], row["s"]), (1, 0, "a"))
            self.assertEqual(tuple(row), (1, 0, "a"))
            self.assertEqual(dict(row), {"id": 1, "n": 0, "s": "a"})
            a, b, c = row
            self.assertEqual((a, b, c), (1, 0, "a"))
            self.assertEqual([tuple(r) for r in t.execute("SELECT id FROM c ORDER BY id")], [(1,), (2,)])
            self.assertIsNone(t.execute("SELECT id FROM c WHERE id=99").fetchone())

    def test_rowcount_is_matched_rows_even_for_same_value_update(self):
        with tx(self.pool) as t:
            self.assertEqual(t.execute("UPDATE c SET n=0 WHERE id=1").rowcount, 1)
            self.assertEqual(t.execute("UPDATE c SET n=0 WHERE id=99").rowcount, 0)
            self.assertTrue(t.in_transaction)

    def test_exception_rolls_back_through_tx(self):
        with self.assertRaises(ValueError), tx(self.pool) as t:
            t.execute("UPDATE c SET n=9 WHERE id=1")
            raise ValueError
        with tx(self.pool) as t:
            self.assertEqual(t.execute("SELECT n FROM c WHERE id=1").fetchone()[0], 0)


class RequestLockTests(TxCase):
    def test_same_request_lock_serializes_and_is_released_after_commit(self):
        order, inside, release = [], threading.Event(), threading.Event()

        def first():
            with tx(self.pool, request_lock="r1"):
                order.append("first-in")
                inside.set()
                release.wait(3)
                order.append("first-out")

        def second():
            inside.wait(3)
            with tx(self.pool, request_lock="r1"):
                order.append("second-in")
        a, b = threading.Thread(target=first), threading.Thread(target=second)
        a.start(); b.start()
        time.sleep(0.5)
        self.assertEqual(order, ["first-in"])                  # 第二个事务被阻塞
        release.set()
        a.join(10); b.join(10)
        self.assertEqual(order, ["first-in", "first-out", "second-in"])

    def test_different_requests_do_not_block_each_other(self):
        with tx(self.pool, request_lock="r1"):
            started = time.monotonic()
            with tx(self.pool, request_lock="r2"):
                pass
            self.assertLess(time.monotonic() - started, 1)

    def test_lock_is_released_on_rollback_and_never_leaks_into_the_pool(self):
        with self.assertRaises(ValueError), tx(self.pool, request_lock="r1"):
            raise ValueError
        started = time.monotonic()
        with tx(self.pool, request_lock="r1"):
            pass
        self.assertLess(time.monotonic() - started, 1)


class DeadlockRetryTests(unittest.TestCase):
    def test_retries_only_deadlocks_and_is_bounded(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) < 3:
                raise pymysql.err.OperationalError(1213, "Deadlock found")
            return "ok"
        self.assertEqual(retry_on_deadlock(flaky, backoff=0), "ok")
        calls.clear()

        def always():
            calls.append(1)
            raise pymysql.err.OperationalError(1213, "Deadlock found")
        with self.assertRaises(pymysql.err.OperationalError):
            retry_on_deadlock(always, attempts=3, backoff=0)
        self.assertEqual(len(calls), 3)
        calls.clear()

        def other():
            calls.append(1)
            raise pymysql.err.OperationalError(1205, "Lock wait timeout")
        with self.assertRaises(pymysql.err.OperationalError):
            retry_on_deadlock(other, backoff=0)
        self.assertEqual(len(calls), 1)                                # 锁等待超时不在此重试


if __name__ == "__main__":
    unittest.main()
