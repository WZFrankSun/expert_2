"""连接池与事务层测试，需要真实 MySQL 8.0.26 测试容器。含故障注入：KILL 连接、COMMIT 响应丢失、死锁、锁等待超时。"""
import sys
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support")]

from fault_proxy import FaultProxy  # noqa: E402
from mysql_env import admin_connect, create_test_database, drop_test_database, load_config  # noqa: E402
from pricing.db.errors import CommitUncertain, DatabaseUnavailable, Kind, PoolClosed, PoolTimeout, classify  # noqa: E402
from pricing.db.pool import ConnectParams, Pool, open_connection, transaction  # noqa: E402


class PoolCase(unittest.TestCase):
    def setUp(self):
        self.cfg = load_config()
        self.db = create_test_database()
        self.addCleanup(drop_test_database, self.db)
        with self.db.connect() as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE c (id INT PRIMARY KEY, n INT)")
            cur.execute("CREATE TABLE t (id INT PRIMARY KEY)")
            cur.execute("INSERT INTO c VALUES (1, 0), (2, 0)")
            conn.commit()

    def params(self, **kw):
        base = dict(host=self.cfg.host, port=self.cfg.port, user=self.cfg.user, password=self.cfg.password,
                    database=self.db.name)
        return ConnectParams(**{**base, **kw})

    def pool(self, size=3, params=None, **kw):
        params = params or self.params()
        pool = Pool(lambda: open_connection(params), size, **kw)
        self.addCleanup(pool.close)
        return pool

    def direct(self, sql, args=None):
        with self.db.connect() as conn, conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()

    def kill(self, connection_id):
        with admin_connect(self.cfg) as adm, adm.cursor() as cur:
            cur.execute(f"KILL {int(connection_id)}")

    @staticmethod
    def conn_id(conn):
        with conn.cursor() as cur:
            cur.execute("SELECT CONNECTION_ID()")
            return cur.fetchone()[0]


class SessionAndBorrowTests(PoolCase):
    def test_session_settings_and_matched_rows_semantics(self):
        pool = self.pool()
        with transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("SELECT @@transaction_isolation, @@sql_mode, @@time_zone, @@autocommit")
            iso, mode, tz, auto = cur.fetchone()
            self.assertEqual((iso, tz, auto), ("READ-COMMITTED", "+00:00", 0))
            self.assertIn("STRICT_ALL_TABLES", mode)
            # 同值更新：SQLite 语义返回匹配行数，必须为 1（FOUND_ROWS）
            self.assertEqual(cur.execute("UPDATE c SET n=0 WHERE id=1"), 1)

    def test_strict_mode_rejects_truncation(self):
        pool = self.pool()
        with self.assertRaises(Exception) as ctx, transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("CREATE TEMPORARY TABLE s (v VARCHAR(3))")
            cur.execute("INSERT INTO s VALUES ('toolong')")
        self.assertEqual(ctx.exception.args[0], 1406)

    def test_concurrent_borrow_return_is_bounded_and_correct(self):
        pool = self.pool(size=3)
        errors = []

        def work():
            try:
                for _ in range(15):
                    with transaction(pool) as conn, conn.cursor() as cur:
                        cur.execute("UPDATE c SET n=n+1 WHERE id=1")
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
        threads = [threading.Thread(target=work) for _ in range(12)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(errors, [])
        self.assertEqual(self.direct("SELECT n FROM c WHERE id=1")[0][0], 180)
        self.assertLessEqual(pool.created, 3)

    def test_exhaustion_times_out_as_pool_timeout(self):
        pool = self.pool(size=1)
        held = pool.acquire()
        with self.assertRaises(PoolTimeout) as ctx:
            pool.acquire(timeout=0.2)
        self.assertNotIsInstance(ctx.exception, DatabaseUnavailable)
        self.assertEqual(pool.created, 1)
        pool.release(held)

    def test_unreachable_database_does_not_leak_slots(self):
        pool = self.pool(size=1, params=self.params(port=1, connect_timeout=1))
        for _ in range(3):
            with self.assertRaises(DatabaseUnavailable):
                pool.acquire(timeout=0.5)

    def test_closed_pool_rejects_acquire(self):
        pool = self.pool()
        pool.close()
        with self.assertRaises(PoolClosed):
            pool.acquire()


class FailureTests(PoolCase):
    def test_idle_connection_killed_by_server_is_replaced(self):
        pool = self.pool(size=1)
        conn = pool.acquire()
        self.kill(self.conn_id(conn))
        pool.release(conn)
        with transaction(pool) as fresh, fresh.cursor() as cur:
            cur.execute("SELECT 1")
        self.assertEqual((pool.created, pool.discarded), (2, 1))

    def test_mid_transaction_disconnect_is_not_replayed(self):
        pool = self.pool(size=2)
        with self.assertRaises(Exception) as ctx, transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("INSERT INTO t VALUES (1)")
            self.kill(self.conn_id(conn))
            cur.execute("INSERT INTO t VALUES (2)")
        self.assertEqual(classify(ctx.exception), Kind.CONNECTION_LOST)
        self.assertEqual(self.direct("SELECT id FROM t"), ())          # 既无第 1 行，也没有被悄悄补发第 2 行
        self.assertGreaterEqual(pool.discarded, 1)
        with transaction(pool) as conn, conn.cursor() as cur:           # 连接池仍可用
            cur.execute("INSERT INTO t VALUES (3)")
        self.assertEqual(self.direct("SELECT id FROM t"), ((3,),))

    def test_commit_response_lost_is_uncertain_and_row_is_committed(self):
        proxy = FaultProxy(self.cfg.host, self.cfg.port)
        self.addCleanup(proxy.stop)
        pool = self.pool(params=self.params(host="127.0.0.1", port=proxy.port, ssl_disabled=True))
        pool.release(pool.acquire())                                     # 先建好连接，避免会话初始化时的 COMMIT 触发注入
        proxy.arm_drop_commit_response()
        with self.assertRaises(CommitUncertain), transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("INSERT INTO t VALUES (7)")
        self.assertTrue(proxy.commit_dropped.wait(2))
        self.assertEqual(pool.discarded, 1)                              # 不确定的连接被丢弃
        self.assertEqual(self.direct("SELECT id FROM t"), ((7,),))       # 事实上已提交：不确定 != 已回滚

    def test_exception_rolls_back_and_connection_is_reused(self):
        pool = self.pool(size=1)
        with self.assertRaises(ValueError), transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("INSERT INTO t VALUES (1)")
            raise ValueError("boom")
        with transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM t")
            self.assertEqual(cur.fetchone()[0], 0)
        self.assertEqual(pool.created, 1)

    def test_connection_with_open_transaction_is_not_returned_to_pool(self):
        pool = self.pool(size=1)
        conn = pool.acquire()
        conn.in_transaction = True
        pool.release(conn)
        self.assertEqual(pool.discarded, 1)
        pool.release(pool.acquire())
        self.assertEqual(pool.created, 2)

    def test_deadlock_is_classified(self):
        pool = self.pool(size=2)
        barrier, kinds = threading.Barrier(2), []

        def run(first, second):
            try:
                with transaction(pool) as conn, conn.cursor() as cur:
                    cur.execute("SELECT n FROM c WHERE id=%s FOR UPDATE", (first,))
                    barrier.wait(5)
                    cur.execute("SELECT n FROM c WHERE id=%s FOR UPDATE", (second,))
            except Exception as exc:  # noqa: BLE001
                kinds.append(classify(exc))
        threads = [threading.Thread(target=run, args=(1, 2)), threading.Thread(target=run, args=(2, 1))]
        [t.start() for t in threads]
        [t.join(30) for t in threads]
        self.assertEqual(kinds, [Kind.DEADLOCK])

    def test_lock_wait_timeout_is_classified_and_transaction_rolled_back(self):
        pool = self.pool(size=2, params=self.params(lock_wait_timeout=1))
        with transaction(pool) as holder, holder.cursor() as cur:
            cur.execute("SELECT n FROM c WHERE id=1 FOR UPDATE")
            with self.assertRaises(Exception) as ctx, transaction(pool) as conn, conn.cursor() as cur2:
                cur2.execute("INSERT INTO t VALUES (99)")
                cur2.execute("UPDATE c SET n=5 WHERE id=1")
            self.assertEqual(classify(ctx.exception), Kind.LOCK_TIMEOUT)
        self.assertEqual(self.direct("SELECT id FROM t"), ())            # 锁超时后整个事务已被显式回滚


class ClassifyTests(unittest.TestCase):
    def test_other_errors_are_not_misclassified(self):
        self.assertEqual(classify(ValueError("x")), Kind.OTHER)


if __name__ == "__main__":
    unittest.main()
