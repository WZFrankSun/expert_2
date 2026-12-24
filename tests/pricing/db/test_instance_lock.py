"""实例锁（GET_LOCK）测试，需要真实 MySQL 8.0.26 测试容器。"""
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support")]

from fault_proxy import FaultProxy  # noqa: E402
from mysql_env import admin_connect, create_test_database, drop_test_database, load_config  # noqa: E402
from pricing.db.instance_lock import InstanceLock, LockNotAcquired, lock_name  # noqa: E402
from pricing.db.pool import ConnectParams, Pool, open_connection, transaction  # noqa: E402


class LockCase(unittest.TestCase):
    def setUp(self):
        self.cfg = load_config()
        self.db = create_test_database()
        self.addCleanup(drop_test_database, self.db)

    def params(self, **kw):
        base = dict(host=self.cfg.host, port=self.cfg.port, user=self.cfg.user, password=self.cfg.password,
                    database=self.db.name)
        return ConnectParams(**{**base, **kw})

    def lock(self, params=None, **kw):
        lock = InstanceLock(params or self.params(), "svc", **{"check_interval": 0.2, "net_timeout": 1.0, **kw})
        self.addCleanup(lock.release)
        return lock

    def kill_lock_connection(self, lock):
        with admin_connect(self.cfg) as adm, adm.cursor() as cur:
            cur.execute(f"KILL {int(lock.connection_id)}")


class MutualExclusionTests(LockCase):
    def test_second_holder_is_refused_then_succeeds_after_release(self):
        first = self.lock()
        first.acquire()
        with self.assertRaises(LockNotAcquired):
            self.lock().acquire()
        first.release()
        again = self.lock()
        again.acquire()
        self.assertTrue(again.alive())

    def test_cross_process_mutual_exclusion(self):
        holder = self.lock()
        holder.acquire()
        code = (
            "import sys; sys.path[:0]=[sys.argv[1]]\n"
            "from pricing.db.instance_lock import InstanceLock, LockNotAcquired\n"
            "from pricing.db.pool import ConnectParams\n"
            "import os\n"
            "p=ConnectParams(host=os.environ['H'],port=int(os.environ['P']),user=os.environ['U'],"
            "password=os.environ['W'],database=os.environ['D'])\n"
            "try:\n    InstanceLock(p,'svc').acquire(); print('ACQUIRED')\n"
            "except LockNotAcquired: print('REFUSED')\n")
        env = {"H": self.cfg.host, "P": str(self.cfg.port), "U": self.cfg.user, "W": self.cfg.password,
               "D": self.db.name, "PATH": __import__("os").environ["PATH"],
               "SYSTEMROOT": __import__("os").environ.get("SYSTEMROOT", "")}
        out = subprocess.run([sys.executable, "-I", "-c", code, str(ROOT)], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(out.stdout.strip(), "REFUSED", out.stderr)

    def test_lock_name_is_bound_to_database_and_service_and_fits_limit(self):
        self.assertNotEqual(lock_name("db1", "svc"), lock_name("db2", "svc"))
        self.assertNotEqual(lock_name("db1", "a"), lock_name("db1", "b"))
        self.assertLessEqual(len(lock_name("d" * 64, "s" * 200)), 64)

    def test_business_pool_is_independent_of_the_lock_connection(self):
        lock = self.lock()
        lock.acquire()
        pool = Pool(lambda: open_connection(self.params()), 2)
        with transaction(pool) as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
        pool.close()
        time.sleep(0.5)
        self.assertTrue(lock.alive())
        with self.assertRaises(LockNotAcquired):
            self.lock().acquire()


class LossTests(LockCase):
    def test_lost_connection_is_detected_and_never_silently_reconnected(self):
        lost = threading.Event()
        lock = self.lock(on_lost=lost.set)
        lock.acquire()
        self.kill_lock_connection(lock)
        self.assertTrue(lost.wait(3))
        self.assertFalse(lock.alive())
        time.sleep(0.6)                                                  # 之后数据库一直正常，旧对象也不得自行重新持锁
        self.assertFalse(lock.alive())
        newcomer = self.lock()
        newcomer.acquire()                                               # 服务端已释放该锁，新实例可以接管
        self.assertTrue(newcomer.alive())

    def test_stalled_network_is_detected_within_window(self):
        proxy = FaultProxy(self.cfg.host, self.cfg.port)
        self.addCleanup(proxy.stop)
        lost, started = threading.Event(), None
        lock = self.lock(self.params(host="127.0.0.1", port=proxy.port), on_lost=lost.set,
                         check_interval=0.3, net_timeout=0.5)
        lock.acquire()
        proxy.blocked.set()
        started = time.monotonic()
        self.assertTrue(lost.wait(5))
        elapsed = time.monotonic() - started
        self.assertLessEqual(elapsed, 0.3 + 0.5 + 1.0)                   # 检测间隔 + 网络超时 + 调度余量
        self.assertFalse(lock.alive())

    def test_normal_release_does_not_report_loss(self):
        lost = threading.Event()
        lock = self.lock(on_lost=lost.set)
        lock.acquire()
        lock.release()
        time.sleep(0.6)
        self.assertFalse(lost.is_set())
        self.assertFalse(lock.alive())


if __name__ == "__main__":
    unittest.main()
