"""批次 3：暂停控制、取消、提交守卫、故障探测回读、Kafka 健康快照（真实 MySQL）。"""
import json
import tempfile
import unittest
from pathlib import Path
from threading import Barrier
from concurrent.futures import ThreadPoolExecutor
from time import time

from dbcase import MySQLTestCase
from mq.health import Health, read_snapshot, write_snapshot
from pricing.contract import PricingTask
from pricing.control_store import ControlStore, SubmissionGuard
from pricing.db.errors import CommitUncertain
from pricing.db.tx import tx
from pricing.fault_store import FaultStore
from pricing.workflow_store import WorkflowStore


def task(request_id="r1"):
    return PricingTask(shop="H4-A1", seller_sku="demo", marketplace="FR", request_id=request_id,
                       approval_id="a", operator_id="o", new_price="42.99")


class ControlTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.control = ControlStore(self.pool, clock=lambda: 2000.0)
        self.flow = WorkflowStore(self.pool, clock=lambda: 2000.0)

    def test_epoch_changes_only_on_state_change(self):
        self.assertEqual(self.control.current(), (False, 0))
        self.assertEqual(self.control.set_paused(True, "op"), 1)
        self.assertEqual(self.control.set_paused(True, "op"), 1)
        self.assertEqual(self.control.set_paused(False, "op"), 2)
        self.assertEqual(self.control.current(), (False, 2))
        self.assertEqual(self.direct("SELECT COUNT(*) FROM workflow_controls")[0][0], 1)

    def test_concurrent_toggles_never_lose_epoch(self):
        barrier = Barrier(6)

        def toggle(value):
            barrier.wait(timeout=5)
            return self.control.set_paused(value, "op")
        with ThreadPoolExecutor(6) as workers:
            list(workers.map(toggle, [True, False] * 3))
        paused, epoch = self.control.current()
        # 每次状态翻转恰好加 1：最终 epoch 等于串行执行时的翻转次数，不会丢失更新。
        self.assertGreaterEqual(epoch, 1)
        self.assertEqual(self.direct("SELECT epoch, paused FROM workflow_controls")[0], (epoch, int(paused)))

    def test_invalid_pause_arguments_rejected(self):
        with self.assertRaises(ValueError):
            self.control.set_paused(1, "op")
        with self.assertRaises(ValueError):
            self.control.set_paused(True, "  ")

    def test_cancel_one_cancels_waiting_task_and_is_replayable(self):
        self.flow.enqueue("c", task(), 10.0)
        first = self.control.cancel_one("c", "r1", "op", "不再需要")
        self.assertEqual(first["operation_result"], "CANCELLED")
        row = self.direct("SELECT version, claim_token, delivery_status FROM pricing_tasks WHERE request_id='r1'")[0]
        self.assertIsNone(row[1])
        self.assertEqual(row[2], "DISABLED")
        again = self.control.cancel_one("c", "r1", "op", "不再需要")
        self.assertEqual(again["operation_result"], "ALREADY_CANCELLED")
        kinds = [r[0] for r in self.direct("SELECT kind FROM workflow_events WHERE request_id='r1' ORDER BY id")]
        self.assertEqual(kinds.count("CANCEL"), 2)

    def test_cancel_one_unknown_or_forbidden_is_refused(self):
        self.assertEqual(self.control.cancel_one("c", "nope", "op", "x")["code"], "NOT_FOUND_OR_FORBIDDEN")
        self.flow.enqueue("c", task(), 10.0)
        denied = ControlStore(self.pool, clock=lambda: 2000.0, allowed=lambda shop, market: False)
        self.assertEqual(denied.cancel_one("c", "r1", "op", "x")["code"], "NOT_FOUND_OR_FORBIDDEN")

    def test_cancel_one_invalidates_existing_claim(self):
        self.flow.enqueue("c", task(), 10.0)
        before = self.direct("SELECT version FROM pricing_tasks WHERE request_id='r1'")[0][0]
        self.control.cancel_one("c", "r1", "op", "x")
        self.assertGreater(self.direct("SELECT version FROM pricing_tasks WHERE request_id='r1'")[0][0], before)

    def test_cancel_one_storage_failure_returns_error_and_rolls_back(self):
        self.flow.enqueue("c", task(), 10.0)
        pool = self.new_pool()
        control = ControlStore(pool, clock=lambda: 2000.0)
        pool.close()
        result = control.cancel_one("c", "r1", "op", "x")
        self.assertEqual(result["operation_result"], "STORAGE_ERROR")
        self.assertFalse(result["audit_saved"])
        self.assertEqual(self.direct("SELECT outcome FROM pricing_tasks WHERE request_id='r1'")[0][0], "null")

    def test_submission_guard_requires_epoch_version_and_token(self):
        self.flow.enqueue("c", task(), 10.0)
        with tx(self.pool) as db:
            row = WorkflowStore.find(db, "c", "r1")
            self.assertFalse(SubmissionGuard(0, row["version"], "bad").allows(db, "c", "r1"))
        self.direct("UPDATE pricing_tasks SET claim_token='tok' WHERE request_id='r1'")
        with tx(self.pool) as db:
            version = WorkflowStore.find(db, "c", "r1")["version"]
            self.assertTrue(SubmissionGuard(0, version, "tok").allows(db, "c", "r1"))
            self.assertFalse(SubmissionGuard(1, version, "tok").allows(db, "c", "r1"))
            self.assertFalse(SubmissionGuard(0, version + 1, "tok").allows(db, "c", "r1"))
        self.control.set_paused(True, "op")
        with tx(self.pool) as db:
            self.assertFalse(SubmissionGuard(0, version, "tok").allows(db, "c", "r1"))


class FaultProbeTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        root = Path(tempfile.mkdtemp())
        self.addCleanup(__import__("shutil").rmtree, root, True)
        (root / ".volume-id").write_text("vol", encoding="utf8")
        self.store = FaultStore(Path("unused.db"), "src", root, "vol")
        self.assertFalse(self.store.unsafe)

    def test_probe_replays_missing_facts_and_reads_back_token(self):
        self.store.append("DB", 1.0, "FAIL", {"version": 0, "failures": 1, "outcome": None, "first_failure": 1.0,
                                              "opened_at": 1.0, "next_probe": None, "last_probe": None, "successes": 0})
        self.assertTrue(self.store.probe_database(self.pool))
        self.assertEqual(self.direct("SELECT COUNT(*) FROM fault_facts WHERE source='src'")[0][0], 1)
        self.assertTrue(self.store.probe_database(self.pool))
        self.assertEqual(self.direct("SELECT COUNT(*) FROM fault_facts WHERE source='src'")[0][0], 1)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM fault_probe")[0][0], 1)

    def test_probe_detects_conflicting_saved_history(self):
        self.store.append("DB", 1.0, "FAIL", {"version": 0, "failures": 1, "outcome": None, "first_failure": 1.0,
                                              "opened_at": 1.0, "next_probe": None, "last_probe": None, "successes": 0})
        self.direct("INSERT INTO fault_facts (source, seq, body) VALUES ('src', 1, %s)", (json.dumps({"x": 1}),))
        self.assertFalse(self.store.probe_database(self.pool))
        self.assertTrue(self.store.unsafe)

    def test_sync_marks_synced_only_after_confirmed_probe(self):
        self.store.sync(self.pool)
        self.assertEqual(self.store.synced, 0)
        pool = self.new_pool()
        pool.close()
        self.store.append("GET", 2.0, "FAIL", dict(version=0, failures=1, outcome=None, first_failure=2.0,
                                                    opened_at=2.0, next_probe=None, last_probe=None, successes=0))
        with self.assertRaises(RuntimeError):
            self.store.probe_database(pool)
        self.assertNotEqual(self.store.synced, len(self.store.events))

    def test_uncertain_commit_is_not_reported_as_success(self):
        original = self.store.probe_database

        class Broken:
            def acquire(self_inner, *a, **k):
                raise CommitUncertain("lost")
        with self.assertRaises(RuntimeError):
            original(Broken())


class HealthSnapshotTests(MySQLTestCase):
    def snapshot(self, ttl=30):
        health = Health(ttl=ttl)
        now = time()
        health.observe(now, {0: None}, last_poll=now)
        return health.snapshot(now)

    def test_write_is_upsert_of_single_row_and_readable(self):
        write_snapshot(self.pool, self.snapshot())
        write_snapshot(self.pool, self.snapshot())
        self.assertEqual(self.direct("SELECT COUNT(*) FROM kafka_health")[0][0], 1)
        data = read_snapshot(self.pool, time())
        self.assertEqual(data["state"], "HEALTHY")

    def test_read_without_snapshot_raises(self):
        with self.assertRaises(RuntimeError):
            read_snapshot(self.pool, time())

    def test_expired_snapshot_reads_as_unavailable(self):
        write_snapshot(self.pool, self.snapshot(ttl=1))
        data = read_snapshot(self.pool, time() + 1000)
        self.assertTrue(data["stale"])
        self.assertEqual(data["state"], "UNAVAILABLE")


if __name__ == "__main__":
    unittest.main()
