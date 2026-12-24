import json
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch

from dbcase import MySQLTestCase
from pricing import approval
from pricing.contract import resolve_target
from pricing.db.tx import tx
from pricing.store import ExecutionStore


def result(status):
    return {"ok": True, "code": status, "message": "", "retryable": False,
            "data": {"execution_status": status}}


class StoreTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.store = self.execution_store()
        self.target = resolve_target("H4-A1", "demo", "FR")

    def claim(self, request_id="r", fingerprint="a", approval_id="approval", target=None):
        initial = result("PRECHECK")
        initial["data"]["approval_id"] = approval_id
        return self.store.claim("client", request_id, fingerprint, target or self.target, initial)

    def test_replay_conflict_and_client_scope(self):
        self.assertEqual(self.claim().kind, "claimed")
        self.assertEqual(self.claim().kind, "replay")
        self.assertEqual(self.claim(fingerprint="b").kind, "conflict")
        self.assertIsNone(self.store.get("another-client", "r"))

    def test_only_one_active_request_per_target(self):
        barrier = Barrier(2)

        def claim(request_id):
            barrier.wait(timeout=3)
            return self.claim(request_id).kind

        with ThreadPoolExecutor(2) as workers:
            self.assertEqual(sorted(workers.map(claim, ("a", "b"))), ["busy", "claimed"])

    def test_transient_precheck_can_be_reclaimed(self):
        self.claim()
        self.assertTrue(self.store.put_result(
            "client", "r", "PRECHECK", "PRECHECK", result("PRECHECK"), retry_precheck=True,
        ))
        self.assertEqual(self.claim().kind, "claimed")

    def test_restart_unknown_retains_lock_until_terminal(self):
        self.claim()
        self.store.put_result("client", "r", "PRECHECK", "SUBMITTING", result("SUBMITTING"))
        new_store = self.execution_store(self.new_pool())
        new_store.recover_on_start()
        recovered = new_store.get("client", "r")
        self.assertEqual(recovered.status, "UNKNOWN")
        self.assertEqual(recovered.result["code"], "PRICE_UPDATE_UNKNOWN")
        self.assertEqual(self.claim("another").kind, "busy")
        self.assertTrue(new_store.put_result("client", "r", "UNKNOWN", "CONFIRMED", result("CONFIRMED")))


class ConcurrencyTests(MySQLTestCase):
    """MySQL 下的并发语义：行级锁取代 SQLite 的整库写锁，互斥必须由唯一索引与命名锁保证。"""
    pool_size = 12

    def setUp(self):
        super().setUp()
        self.store = self.execution_store()

    def run_parallel(self, calls):
        barrier = Barrier(len(calls))

        def run(call):
            barrier.wait(timeout=5)
            return call()
        with ThreadPoolExecutor(len(calls)) as workers:
            return list(workers.map(run, calls))

    def claim(self, request_id, fingerprint="a", sku="demo", approval_id="approval"):
        target = resolve_target("H4-A1", sku, "FR")
        initial = result("PRECHECK")
        initial["data"]["approval_id"] = approval_id
        return self.store.claim("client", request_id, fingerprint, target, initial)

    def test_many_requests_same_listing_only_one_claimed(self):
        kinds = [c.kind for c in self.run_parallel([lambda i=i: self.claim(f"r{i}") for i in range(8)])]
        self.assertEqual(sorted(kinds), ["busy"] * 7 + ["claimed"])
        self.assertEqual(self.direct("SELECT COUNT(*) FROM executions WHERE occupied=1")[0][0], 1)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM approval_executions WHERE pending=1")[0][0], 1)

    def test_same_request_concurrently_is_claimed_once_then_replayed(self):
        kinds = [c.kind for c in self.run_parallel([lambda: self.claim("same") for _ in range(6)])]
        self.assertEqual(sorted(kinds), ["claimed"] + ["replay"] * 5)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM executions")[0][0], 1)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM execution_events")[0][0], 1)

    def test_same_request_different_params_concurrently_conflicts(self):
        kinds = sorted(c.kind for c in self.run_parallel(
            [lambda: self.claim("same", fingerprint="a"), lambda: self.claim("same", fingerprint="b")]))
        self.assertEqual(kinds, ["claimed", "conflict"])

    def test_different_listings_do_not_block_each_other(self):
        kinds = [c.kind for c in self.run_parallel([lambda i=i: self.claim(f"r{i}", sku=f"sku{i}", approval_id=f"a{i}")
                                                   for i in range(8)])]
        self.assertEqual(kinds, ["claimed"] * 8)

    def test_atomic_rollback_leaves_no_partial_rows(self):
        with patch.object(self.store, "_audit", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.claim("r")
        for table in ("executions", "approval_executions", "execution_events"):
            self.assertEqual(self.direct(f"SELECT COUNT(*) FROM {table}")[0][0], 0)


class TransitionTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.store = self.execution_store()
        self.target = resolve_target("H4-A1", "demo", "FR")
        initial = result("PRECHECK")
        initial["data"]["approval_id"] = "approval"
        self.assertEqual(self.store.claim("client", "r", "a", self.target, initial).kind, "claimed")

    def evidence(self):
        return tuple(self.direct("SELECT stage, consumption, pending FROM approval_executions WHERE request_id='r'")[0])

    def test_put_result_requires_expected_status(self):
        self.assertFalse(self.store.put_result("client", "r", "SUBMITTING", "UNKNOWN", result("UNKNOWN")))
        self.assertTrue(self.store.put_result("client", "r", "PRECHECK", "SUBMITTING", result("SUBMITTING")))
        self.assertEqual(self.evidence(), ("SUBMITTING", "LOCKED", 1))
        self.assertFalse(self.store.put_result("client", "r", "PRECHECK", "SUBMITTING", result("SUBMITTING")))

    def test_terminal_status_releases_occupancy_and_consumes_approval(self):
        self.store.put_result("client", "r", "PRECHECK", "SUBMITTING", result("SUBMITTING"))
        self.store.put_result("client", "r", "SUBMITTING", "SUBMITTED", result("SUBMITTED"), event_at=12.5)
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 1))               # 已受理：审批已消耗，但仍占用商品直到回查确认
        self.assertEqual(self.direct("SELECT occupied, submission_t0 FROM executions")[0], (1, 12.5))
        self.store.put_result("client", "r", "SUBMITTED", "CONFIRMED", result("CONFIRMED"))
        self.assertEqual(self.direct("SELECT occupied FROM executions")[0][0], 0)
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 0))

    def test_close_precheck_inserts_when_never_claimed_and_updates_only_when_allowed(self):
        target = resolve_target("H4-A1", "other", "FR")
        with tx(self.pool) as db:
            self.assertTrue(ExecutionStore.close_precheck(
                db, "client", "new", "f", target, result("FAILED"), approval_id="ap"))
        self.assertEqual(self.direct("SELECT status, occupied FROM executions WHERE request_id='new'")[0], ("FAILED", 0))
        self.assertEqual(self.direct("SELECT evidence FROM approval_executions WHERE request_id='new'")[0][0],
                         "NEVER_CLAIMED")
        # 仍被占用且未声明 close_ready：不允许关闭
        with tx(self.pool) as db:
            self.assertFalse(ExecutionStore.close_precheck(db, "client", "r", "a", self.target, result("FAILED")))
            self.assertTrue(ExecutionStore.close_precheck(
                db, "client", "r", "a", self.target, result("FAILED"), close_ready=True))
        self.assertEqual(self.direct("SELECT status, occupied FROM executions WHERE request_id='r'")[0], ("FAILED", 0))
        self.assertEqual(self.evidence(), ("NOT_SENT", "AVAILABLE", 0))

    def test_recover_on_start_converts_submitting_and_clears_stale_claims(self):
        self.direct("INSERT INTO pricing_tasks (client_id, request_id, task, claim_token, post_epoch) "
                    "VALUES ('client', 'r', '{}', 'tok', 3)")
        self.store.put_result("client", "r", "PRECHECK", "SUBMITTING", result("SUBMITTING"))
        self.store.recover_on_start()
        self.store.recover_on_start()                                         # 幂等
        self.assertEqual(self.direct("SELECT status, occupied FROM executions")[0], ("UNKNOWN", 1))
        self.assertEqual(self.direct("SELECT claim_token, post_epoch FROM pricing_tasks")[0], (None, None))
        self.assertEqual(self.evidence(), ("UNKNOWN", "LOCKED", 1))

    def task(self):
        from pricing.contract import PricingTask
        return PricingTask(shop="H4-A1", seller_sku="demo", marketplace="FR", request_id="r",
                           approval_id="approval", operator_id="o", new_price="42.99")

    def prepare_start(self, epoch=1, post_epoch=1):
        from dataclasses import astuple
        task, target, fingerprint = self.task().normalized()
        self.direct("UPDATE executions SET fingerprint=%s", (fingerprint,))
        self.direct("UPDATE approval_executions SET fingerprint=%s", (fingerprint,))
        data = {"execution_status": "PRECHECK", "request_id": "r", "approval_id": "approval"}
        self.direct("UPDATE executions SET result=%s", (json.dumps({**result("PRECHECK"), "data": data}),))
        self.direct("INSERT INTO pricing_tasks (client_id, request_id, task, post_epoch) VALUES ('client','r',%s,%s)",
                    (json.dumps(task.__dict__ if hasattr(task, "__dict__") else {}), post_epoch))

        class Guard:
            def __init__(self, epoch): self.epoch = epoch
            def allows(self, db, client_id, request_id): return True
        return task, Guard(epoch)

    def test_start_ready_moves_to_submitting_and_consumes_epoch(self):
        task, guard = self.prepare_start()
        self.direct("DELETE FROM execution_events")
        self.direct("INSERT INTO execution_events (client_id, request_id, status, result, event_at) "
                    "VALUES ('client','r','PRECHECK','{}','t')")
        preview = self.store.start_ready("client", task, guard)
        self.assertEqual(preview["data"]["execution_status"], "SUBMITTING")
        self.assertEqual(self.direct("SELECT status FROM executions")[0][0], "SUBMITTING")
        self.assertIsNone(self.direct("SELECT post_epoch FROM pricing_tasks")[0][0])
        self.assertEqual(self.evidence(), ("SUBMITTING", "LOCKED", 1))

    def test_start_ready_with_stale_epoch_returns_to_retry_precheck(self):
        task, guard = self.prepare_start(epoch=2, post_epoch=1)
        self.direct("DELETE FROM execution_events")
        self.direct("INSERT INTO execution_events (client_id, request_id, status, result, event_at) "
                    "VALUES ('client','r','PRECHECK','{}','t')")
        self.assertIsNone(self.store.start_ready("client", task, guard))
        self.assertEqual(self.direct("SELECT status, occupied, retry_precheck FROM executions")[0], ("PRECHECK", 0, 1))

    def test_start_ready_without_epoch_does_nothing(self):
        task, guard = self.prepare_start(post_epoch=None)
        self.assertIsNone(self.store.start_ready("client", task, guard))
        self.assertEqual(self.direct("SELECT status FROM executions")[0][0], "PRECHECK")

    def test_listing_hold_distinguishes_active_and_locked(self):
        self.assertEqual(self.store.listing_hold(self.target, 0.0, 60.0), "ACTIVE")
        self.assertIsNone(self.store.listing_hold(resolve_target("H4-A1", "free", "FR"), 0.0, 60.0))

    def test_review_inventory_uses_ordinal_numbers(self):
        with tx(self.pool) as db:
            findings = approval.review_inventory(db)
        self.assertEqual([f[0] for f in findings], list(range(1, len(findings) + 1)))


if __name__ == "__main__":
    unittest.main()
