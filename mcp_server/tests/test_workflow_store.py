"""WorkflowStore 在真实 MySQL 上的行为：幂等入队、并发领取（SKIP LOCKED）、乐观锁、故障退避、触发器语义。"""
import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

from dbcase import MySQLTestCase
from pricing.contract import PricingTask
from pricing.store import ExecutionStore, RequestConflict
from pricing.workflow_store import WorkflowStore


def task(request_id="r1", price="42.99"):
    return PricingTask(shop="H4-A1", seller_sku="demo", marketplace="FR", request_id=request_id,
                       approval_id="a", operator_id="o", new_price=price)


class WorkflowStoreCase(MySQLTestCase):
    pool_size = 12

    def setUp(self):
        super().setUp()
        self.store = WorkflowStore(self.pool, clock=lambda: 1000.0)

    def run_parallel(self, calls):
        barrier = Barrier(len(calls))

        def run(call):
            barrier.wait(timeout=5)
            return call()
        with ThreadPoolExecutor(len(calls)) as workers:
            return list(workers.map(run, calls), )

    def row(self, request_id="r1"):
        return self.direct("SELECT version, claim_token, next_attempt_at FROM pricing_tasks WHERE request_id=%s",
                           (request_id,))[0]


class EnqueueTests(WorkflowStoreCase):
    def test_enqueue_is_idempotent_and_records_one_event(self):
        first = self.store.enqueue("c", task(), 10.0)
        second = self.store.enqueue("c", task(), 11.0)
        self.assertTrue(first.newly_enqueued)
        self.assertFalse(second.newly_enqueued)
        self.assertEqual(second.next_attempt_at, 10.0)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM workflow_events WHERE kind='ENQUEUE'")[0][0], 1)

    def test_enqueue_rejects_changed_parameters(self):
        self.store.enqueue("c", task(), 10.0)
        with self.assertRaises(RequestConflict):
            self.store.enqueue("c", task(price="40.00"), 10.0)

    def test_concurrent_duplicate_delivery_enqueues_once(self):
        results = self.run_parallel([lambda: self.store.enqueue("c", task(), 10.0) for _ in range(6)])
        self.assertEqual(sorted(r.newly_enqueued for r in results), [False] * 5 + [True])
        self.assertEqual(self.direct("SELECT COUNT(*) FROM pricing_tasks")[0][0], 1)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM workflow_events WHERE kind='ENQUEUE'")[0][0], 1)

    def test_concurrent_same_id_different_parameters_never_both_succeed(self):
        def attempt(price):
            try:
                self.store.enqueue("c", task(price=price), 10.0)
                return "ok"
            except RequestConflict:
                return "conflict"
        outcomes = self.run_parallel([lambda: attempt("42.99"), lambda: attempt("40.00")])
        self.assertEqual(sorted(outcomes), ["conflict", "ok"])
        self.assertEqual(self.direct("SELECT COUNT(*) FROM pricing_tasks")[0][0], 1)

    def test_enqueue_conflicts_with_existing_execution_record(self):
        executions = self.execution_store()
        t, target, fingerprint = task().normalized()
        initial = {"ok": True, "code": "PRECHECK", "message": "", "retryable": False,
                   "data": {"execution_status": "PRECHECK", "approval_id": "a"}}
        self.assertEqual(executions.claim("c", "r1", fingerprint, target, initial).kind, "claimed")
        self.assertTrue(self.store.enqueue("c", task(), 10.0).newly_enqueued)          # 参数一致：可入队，不冲突
        with self.assertRaises(RequestConflict):
            self.store.enqueue("c", task(price="1.00"), 10.0)


class ClaimTests(WorkflowStoreCase):
    def test_each_due_task_is_claimed_by_exactly_one_worker(self):
        for i in range(10):
            self.store.enqueue("c", task(f"r{i:02d}"), 5.0 + i)

        def drain():
            got = []
            while (lease := self.store.claim_due("c", 100.0, "ANY")) is not None:
                got.append((lease.state.task.request_id, lease.token))
            return got
        claimed = [item for part in self.run_parallel([drain] * 6) for item in part]
        self.assertEqual(sorted(r for r, _ in claimed), [f"r{i:02d}" for i in range(10)])
        self.assertEqual(len({t for _, t in claimed}), 10)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM pricing_tasks WHERE claim_token IS NOT NULL")[0][0], 10)

    def test_claim_order_prefers_urgent_verification_then_next_attempt(self):
        self.store.enqueue("c", task("early"), 1.0)
        self.store.enqueue("c", task("urgent"), 2.0)
        self.direct("UPDATE pricing_tasks SET verification_deadline=101.0 WHERE request_id='urgent'")
        lease = self.store.claim_due("c", 100.0, "ANY")
        self.assertEqual(lease.state.task.request_id, "urgent")
        self.assertEqual(self.store.claim_due("c", 100.0, "ANY").state.task.request_id, "early")
        self.assertIsNone(self.store.claim_due("c", 100.0, "ANY"))

    def test_not_due_and_foreign_client_tasks_are_not_claimed(self):
        self.store.enqueue("c", task("later"), 500.0)
        self.store.enqueue("other", task("theirs"), 1.0)
        self.assertIsNone(self.store.claim_due("c", 100.0, "ANY"))

    def test_manual_pause_hides_new_precheck_work(self):
        self.store.enqueue("c", task(), 1.0)
        self.direct("UPDATE workflow_controls SET paused=1, epoch=1 WHERE id=1")
        self.assertIsNone(self.store.claim_due("c", 100.0, "ANY"))
        self.assertEqual(self.store.due_heads("c", 100.0, ["ANY"]), {})


class SaveAndFaultTests(WorkflowStoreCase):
    def lease(self, request_id="r1", due=5.0):
        self.store.enqueue("c", task(request_id), due)
        return self.store.claim_due("c", 100.0, "ANY")

    def test_save_requires_current_version_and_token(self):
        lease = self.lease()
        state = replace(lease.state, next_attempt_at=50.0)
        self.assertTrue(self.store.save_claim(lease, state))
        version, token, due = self.row()
        self.assertEqual((token, due), (None, 50.0))
        self.assertFalse(self.store.save_claim(lease, state))               # 旧租约不能再次覆盖
        self.assertEqual(self.row()[0], version)

    def test_fault_retry_isolate_and_stale(self):
        lease = self.lease()
        delays = (10.0, 20.0)
        self.assertEqual(self.store.fault("c", "r1", 90.0, "boom", delays, transient=True,
                                          version=lease.version, token=lease.token), "RETRY")
        version, token, due = self.row()
        self.assertEqual((token, due), (None, 100.0))                       # 租约被释放，下次执行时间为 now+delay
        self.assertEqual(self.store.fault("c", "r1", 90.0, "boom", delays, transient=True,
                                          version=lease.version, token=lease.token), "STALE")
        lease2 = self.store.claim_due("c", 200.0, "ANY")
        self.assertEqual(self.store.fault("c", "r1", 190.0, "x", delays, transient=False,
                                          version=lease2.version, token=lease2.token), "ISOLATED")
        self.assertIsNone(self.row()[2])

    def test_fault_with_same_due_value_still_releases_the_claim(self):
        # SQLite 的触发器在 SET 列出现 next_attempt_at 时即使值不变也会让旧租约失效；
        # MySQL 只在值变化时触发，所以 fault 显式释放租约，这里固定该行为。
        lease = self.lease(due=100.0)
        self.assertEqual(self.store.fault("c", "r1", 90.0, "boom", (10.0,), transient=True,
                                          version=lease.version, token=lease.token), "RETRY")
        version, token, due = self.row()
        self.assertEqual((token, due), (None, 100.0))
        self.assertEqual(version, lease.version + 1)

    def test_trigger_difference_documented_same_value_update_keeps_claim(self):
        lease = self.lease(due=100.0)
        self.direct("UPDATE pricing_tasks SET next_attempt_at=100.0 WHERE request_id='r1'")   # 同值
        self.assertEqual(self.row()[:2], (lease.version, lease.token))                           # MySQL：租约保留
        self.direct("UPDATE pricing_tasks SET next_attempt_at=101.0 WHERE request_id='r1'")   # 值变化
        version, token, _ = self.row()
        self.assertEqual((version, token), (lease.version + 1, None))                            # 租约失效

    def test_begin_verify_needs_matching_lease_and_submitted_execution(self):
        lease = self.lease()
        self.direct("UPDATE pricing_tasks SET verification_deadline=500.0 WHERE request_id='r1'")
        lease = replace(lease, state=replace(lease.state, verification_attempts=0), kind="VERIFY")
        self.assertFalse(self.store.begin_verify(lease, 100.0))             # 没有 SUBMITTED/UNKNOWN 的执行记录
        self.assertEqual(self.direct("SELECT verification_attempts FROM pricing_tasks")[0][0], 0)


class MiscTests(WorkflowStoreCase):
    def test_heartbeat_upsert_keeps_last_progress(self):
        self.store.heartbeat("c", 10.0, "RUNNING", 9.0, 0)
        self.store.heartbeat("c", 20.0, "RUNNING", None, 2)
        self.assertEqual(self.direct("SELECT status, heartbeat_at, last_progress_at, consecutive_errors "
                                     "FROM workflow_health")[0], ("RUNNING", 20.0, 9.0, 2))

    def test_get_decodes_state(self):
        self.store.enqueue("c", task(), 10.0)
        state = self.store.get("c", "r1")
        self.assertEqual((state.task.request_id, state.next_attempt_at, state.delivery_status), ("r1", 10.0, "NOT_READY"))
        self.assertIsNone(self.store.get("c", "missing"))

    def test_probe_target_prefers_most_recently_enqueued_authorized_task(self):
        class Access:
            client_id, can_read = "c", True
            allowed_shops, allowed_marketplaces = {"H4-A1"}, {"FR"}
        self.store.enqueue("c", PricingTask(shop="H4-A1", seller_sku="old", marketplace="FR", request_id="a",
                                            approval_id="x", operator_id="o", new_price="1.00"), 1.0)
        self.store.enqueue("c", PricingTask(shop="H4-A1", seller_sku="new", marketplace="FR", request_id="b",
                                            approval_id="x", operator_id="o", new_price="1.00"), 2.0)
        self.assertEqual(self.store.probe_target(Access()).seller_sku, "new")


if __name__ == "__main__":
    unittest.main()
