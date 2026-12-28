from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from unittest.mock import patch

from pricing.contract import PricingTask
from pricing.workflow import PricingWorkflow
from pricing.db.tx import tx
from test_update import PricingCase, quote


class ApprovalTests(PricingCase):
    def task(self, request_id):
        return PricingTask(**self.target, request_id=request_id, approval_id="a", operator_id="o", new_price="42.99")

    def test_competing_claims(self):
        barrier = Barrier(2)

        def claim(request_id):
            task, target, fingerprint = self.task(request_id).normalized()
            barrier.wait(timeout=3)
            return self.store.claim("client", request_id, fingerprint, target,
                                    {"data": {"approval_id": task.approval_id}}).kind

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sorted(pool.map(claim, ("one", "two"))), ["busy", "claimed"])
        self.assertEqual(self.direct("SELECT COUNT(*) FROM approval_executions WHERE pending=1")[0][0], 1)

    def test_atomic_rollback(self):
        with patch.object(self.store, "_audit", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.update()
        with tx(self.pool) as db:
            for table in ("executions", "approval_executions", "execution_events"):
                self.assertEqual(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)
        self.http.get_item.assert_not_called()

    def test_replay_and_new_approval_after_confirmation(self):
        self.update()
        self.http.get_item.return_value = quote("42.99")
        self.assertEqual(self.query(request_id="r")["data"]["execution_status"], "CONFIRMED")
        self.assertEqual(self.update()["data"]["execution_status"], "CONFIRMED")
        self.access = replace(self.access, client_id="other")
        denied = self.update(request_id="r2")
        self.assertEqual(denied["code"], "APPROVAL_CONSUMED")
        self.assertEqual(denied["data"]["execution_status"], "REJECTED")
        self.http.get_item.return_value = quote()
        self.assertTrue(self.update(request_id="r3", approval_id="new")["ok"])
        self.assertTrue(self.update(request_id="r4", seller_sku="other")["ok"])
        self.assertEqual(self.http.modify_price.call_count, 3)

    def test_normalization_and_fingerprint(self):
        self.update(dry_run=True, new_price="35", marketplace="GB")
        self.http.get_item.return_value = quote("42.99", currency="GBP")
        self.assertTrue(self.update(marketplace="UK")["ok"])
        self.assertTrue(self.update(request_id="next", marketplace="GB", new_price="042.990")["ok"])
        for index, changes in enumerate((dict(reason="changed"), dict(new_price="42.98"),
                                         dict(operator_id="new"), dict(expected_current_price="42.99"))):
            result = self.update(request_id=f"x{index}", marketplace="GB", **changes)
            self.assertEqual(result["code"], "APPROVAL_CONFLICT")
            self.assertFalse(result["retryable"])
        self.http.modify_price.assert_not_called()

    def test_retrying_precheck_blocks_other_owner(self):
        from integrations.sp_http import UpstreamError
        self.http.get_item.side_effect = UpstreamError("timeout")
        self.assertTrue(self.update()["retryable"])
        self.assertEqual(self.update(request_id="new", approval_id="new")["code"], "LISTING_BUSY")
        self.http.get_item.side_effect = None
        self.assertTrue(self.update()["ok"])
        self.http.modify_price.assert_called_once()

    def test_missing_history_isolates_without_rejection(self):
        self.update(new_price="49.99")
        with tx(self.pool) as db:
            db.execute("DELETE FROM approval_executions")
        self.assertEqual(self.update(request_id="new")["code"], "APPROVAL_REVIEW")
        workflow = PricingWorkflow(self.service, self.access)
        workflow.enqueue(self.task("queued"))
        with self.assertLogs("pricing.workflow", level="ERROR"):
            self.assertTrue(workflow.run_once())
        state = workflow.get("queued")
        self.assertIsNone(state.outcome)
        self.assertIsNone(state.next_attempt_at)
        self.http.modify_price.assert_not_called()

    def test_isolated_approval_review_is_reported_and_stays_blocked(self):
        self.update(new_price="49.99")
        with tx(self.pool) as db:
            db.execute("DELETE FROM approval_executions")
        now = 1000.0
        workflow = PricingWorkflow(self.service, self.access, clock=lambda: now)
        workflow.enqueue(self.task("queued"))
        with self.assertLogs("pricing.workflow", level="ERROR"):
            workflow.run_once()
        now += 31
        workflow.run_once()
        outcome = workflow.get("queued").outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("FAILED", "INTERNAL_ERROR"))
        self.assertEqual(self.update(request_id="new")["code"], "APPROVAL_REVIEW")
        self.http.modify_price.assert_not_called()

    def test_workflow_reports_business_conflict(self):
        self.update(new_price="49.99")
        workflow = PricingWorkflow(self.service, self.access)
        workflow.enqueue(self.task("next"))
        self.assertTrue(workflow.run_once())
        outcome = workflow.get("next").outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("REJECTED", "APPROVAL_CONFLICT"))
        self.http.modify_price.assert_not_called()

    def test_exhausted_waiter_does_not_block_fresh_approval(self):
        self.update()
        t0 = self.store.get("client", "r").submission_t0
        now = t0
        workflow = PricingWorkflow(self.service, self.access, clock=lambda: now)
        workflow.enqueue(self.task("waiting"))
        # Wait while the direct owner is inside its verification window, then fail as locked.
        for now in (t0, t0 + 901):
            self.assertTrue(workflow.run_once())
        self.assertEqual(workflow.get("waiting").outcome["code"], "LISTING_LOCKED")
        self.http.get_item.return_value = quote("42.99")
        self.assertEqual(self.query(request_id="r")["data"]["execution_status"], "CONFIRMED")
        self.assertEqual(self.update(request_id="fresh", approval_id="fresh")["code"], "PRICE_ALREADY_AT_TARGET")

    def test_conflicting_state_requires_review(self):
        self.update(new_price="49.99")
        with tx(self.pool) as db:
            db.execute("UPDATE approval_executions SET consumption='LOCKED' WHERE pending=0")
        self.assertEqual(self.update(request_id="new")["code"], "APPROVAL_REVIEW")
