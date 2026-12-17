import json
import sqlite3
import tempfile
from contextlib import closing
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch

import requests

from integrations.result_http import ResultHttpClient
from integrations.sp_http import SpHttpClient, UpstreamError
from pricing.service import ClientAccess, PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow, WorkflowPolicy
from pricing.workflow_store import PricingTask
from test_update import quote


def response(status: int) -> requests.Response:
    reply = requests.Response()
    reply.status_code = status
    reply._content_consumed = True
    return reply


class WorkflowCase(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory) / "pricing.sqlite3"
        self.now = 100.0
        self.upstream = Mock(spec=SpHttpClient)
        self.upstream.get_item.return_value = quote("49.99")
        self.upstream.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
        self.receiver = Mock(spec=requests.Session)
        self.receiver.post.return_value = response(204)
        self.policy = WorkflowPolicy()
        self.access = ClientAccess("offline-platform", True, True, frozenset({"H4-A1"}), frozenset({"FR"}))
        self.task = PricingTask(
            request_id="test-request", shop="H4-A1", seller_sku="DEMO-SKU", marketplace="FR",
            approval_id="approval-1", operator_id="operator-1", new_price="42.99",
        )
        self.restart()

    def restart(self):
        self.pricing = PricingService(self.upstream, ExecutionStore(self.path))
        with self.pricing.store.serving():
            self.pricing.store.recover_on_start()
        client = ResultHttpClient("http://receiver.invalid/mocked-results", session=self.receiver)
        self.workflow = PricingWorkflow(self.pricing, self.access, client, policy=self.policy, clock=lambda: self.now)

    def run_step(self, after=0):
        self.now += after
        self.assertTrue(self.workflow.run_once())
        return self.workflow.get(self.task.request_id)


class WorkflowTests(WorkflowCase):
    def test_confirmed_requires_target_amount_and_original_currency(self):
        self.upstream.get_item.side_effect = [quote("49.99"), quote("49.99"), quote("42.99", "GBP"), quote("42.99")]
        self.workflow.enqueue(self.task)
        self.workflow.enqueue(self.task)
        with self.assertRaisesRegex(ValueError, "已用于其他"):
            self.workflow.enqueue(replace(self.task, new_price="41.99"))
        self.assertIsNone(self.run_step().outcome)
        self.assertFalse(self.workflow.run_once())
        self.assertIsNone(self.run_step(after=2).outcome)
        self.assertIsNone(self.run_step(after=5).outcome)
        self.receiver.post.assert_not_called()
        self.restart()
        self.assertFalse(self.workflow.run_once())
        state = self.run_step(after=10)
        self.assertEqual(state.verification_attempts, 3)
        self.assertEqual(state.outcome["status"], "CONFIRMED")
        self.assertEqual(state.outcome["old_price"], "49.99")
        self.assertEqual(state.outcome["actual_price"], "42.99")
        self.assertEqual(state.outcome["actual_currency"], "EUR")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual(self.workflow.enqueue(self.task).delivery_status, "DELIVERED")
        self.assertFalse(self.workflow.run_once())
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()

    def test_submission_timeout_and_transient_read_retry_same_request(self):
        self.upstream.modify_price.side_effect = UpstreamError("simulated submission timeout")
        self.upstream.get_item.side_effect = [quote("49.99"), UpstreamError("read timeout"), quote("42.99")]
        self.workflow.enqueue(self.task)
        self.run_step()
        self.assertIsNone(self.run_step(after=2).outcome)
        self.receiver.post.assert_not_called()
        self.restart()
        outcome = self.run_step(after=5).outcome
        self.assertEqual(outcome["status"], "CONFIRMED")
        self.assertEqual(outcome["request_id"], self.task.request_id)
        self.assertIsNone(outcome["amazon_submission_id"])
        self.upstream.modify_price.assert_called_once()

    def test_restart_after_submitting_resumes_verification_without_another_post(self):
        # A process exit bypasses ordinary Exception handlers, unlike a recoverable IO interruption.
        self.upstream.modify_price.side_effect = SystemExit("simulated process stop")
        self.workflow.enqueue(self.task)
        with self.assertRaises(SystemExit):
            self.workflow.run_once()
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTING")
        self.restart()
        self.assertIsNone(self.run_step().outcome)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(after=2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_existing_mcp_execution_is_reused_and_confirmed_receipt_survives_restart(self):
        self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.workflow.enqueue(self.task)
        self.assertIsNone(self.run_step().outcome)
        self.upstream.get_item.return_value = quote("42.99")
        self.pricing.get_price(
            self.access, shop=self.task.shop, seller_sku=self.task.seller_sku,
            marketplace=self.task.marketplace, request_id=self.task.request_id,
        )
        self.restart()
        outcome = self.run_step(after=60).outcome
        self.assertEqual(outcome["status"], "CONFIRMED")
        self.assertEqual(outcome["actual_price"], "42.99")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()

    def test_waiting_for_mcp_submission_does_not_spend_a_verification_attempt(self):
        started = Event()
        release = Event()

        def finish_submission(*_args):
            started.set()
            if not release.wait(5.0):
                raise TimeoutError("Test did not release the active submission")
            return {"status": "ACCEPTED", "submissionId": "mcp-submission"}

        self.upstream.modify_price.side_effect = finish_submission
        with ThreadPoolExecutor(max_workers=1) as worker:
            submission = worker.submit(self.pricing.update_price, self.access, **asdict(self.task), dry_run=False)
            try:
                self.assertTrue(started.wait(5.0))
                self.workflow.enqueue(self.task)
                self.run_step()
                self.assertEqual(self.run_step(after=2).verification_attempts, 0)
                self.receiver.post.assert_not_called()
            finally:
                release.set()
            self.assertEqual(submission.result(timeout=5.0)["data"]["execution_status"], "SUBMITTED")
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(after=0.25).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_deadline_survives_restart_and_does_not_report_precheck_as_actual_price(self):
        self.policy = replace(self.policy, verification_timeout=1.0)
        self.restart()
        self.workflow.enqueue(self.task)
        self.run_step()
        self.restart()
        outcome = self.run_step(after=1).outcome
        self.assertEqual(outcome["status"], "UNKNOWN")
        self.assertEqual(outcome["code"], "PRICE_VERIFICATION_TIMEOUT")
        self.assertIsNone(outcome["actual_price"])
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTED")
        self.upstream.get_item.assert_called_once()
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")

    def test_attempt_limit_uses_last_actual_quote_and_retains_unresolved_execution(self):
        self.policy = replace(self.policy, verification_attempts=2)
        self.restart()
        self.upstream.get_item.side_effect = [quote("49.99"), quote("41.99", "GBP"), UpstreamError("read timeout")]
        self.workflow.enqueue(self.task)
        self.run_step()
        self.assertIsNone(self.run_step(after=2).outcome)
        outcome = self.run_step(after=5).outcome
        self.assertEqual(outcome["status"], "UNKNOWN")
        self.assertEqual(outcome["actual_price"], "41.99")
        self.assertEqual(outcome["actual_currency"], "GBP")
        self.assertEqual(outcome["currency"], "EUR")
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTED")

    def test_no_change_is_a_final_result_without_a_listing_post(self):
        self.upstream.get_item.return_value = quote("42.99")
        self.workflow.enqueue(self.task)
        state = self.run_step()
        self.assertEqual(state.outcome["status"], "NO_CHANGE")
        self.assertEqual(state.outcome["actual_price"], "42.99")
        self.assertEqual(state.verification_attempts, 0)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_not_called()

    def test_submit_rejection_delivers_sanitized_reasons_after_restart(self):
        self.upstream.modify_price.return_value = {"status": "INVALID", "issues": [
            {"severity": "WARNING", "message": "unrelated"},
            {"severity": "ERROR", "code": "LOW", "message": "below minimum token=private"},
            {"code": "INVALID_PRICE"},
        ]}
        self.workflow.enqueue(self.task)
        self.run_step()
        self.restart()
        self.run_step()
        body = self.receiver.post.call_args.kwargs["json"]
        self.assertEqual(body["code"], "PRICE_UPDATE_REJECTED")
        self.assertEqual(body["rejection_reasons"], [
            {"code": "LOW", "message": "below minimum [redacted]"}, {"code": "INVALID_PRICE"},
        ])
        self.upstream.modify_price.assert_called_once()

    def test_verify_rejection_only_delivers_current_price_errors(self):
        issue = {"submissionId": "s1", "severity": "ERROR", "attributeNames": ["our_price"]}
        self.upstream.get_item.side_effect = [quote(), quote(issues=[
            dict(issue, submissionId="old", message="historic"),
            dict(issue, attributeNames=["title"], message="title"),
            dict(issue, severity="WARNING", message="warning"),
            dict(issue, code="LIMIT", message="price limit"),
        ])]
        self.workflow.enqueue(self.task)
        self.run_step()
        self.run_step(after=2)
        self.run_step()
        body = self.receiver.post.call_args.kwargs["json"]
        self.assertEqual(body["status"], "REJECTED")
        self.assertEqual(body["rejection_reasons"], [{"code": "LIMIT", "message": "price limit"}])

    def test_known_rejection_and_failure_finish_without_verification(self):
        for result, status, code in (
            ({"status": "INVALID"}, "REJECTED", "PRICE_UPDATE_REJECTED"),
            (UpstreamError("rejected service credential", http_status=401, known_not_submitted=True),
             "FAILED", "UPSTREAM_AUTH_FAILED"),
        ):
            with self.subTest(status=status):
                self.upstream.modify_price.side_effect = [result]
                self.task = replace(self.task, request_id=status)
                self.workflow.enqueue(self.task)
                state = self.run_step()
                self.assertEqual(state.outcome["status"], status)
                self.assertEqual(state.outcome["code"], code)
                self.assertEqual(state.verification_attempts, 0)
                self.assertEqual(self.run_step().delivery_status, "DELIVERED")

    def test_delivery_retry_and_restart_keep_original_payload(self):
        self.receiver.post.side_effect = [requests.ReadTimeout(), response(503), response(204)]
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        confirmed = self.run_step(after=2).outcome
        self.restart()
        first = self.run_step()
        self.assertEqual(first.delivery_status, "PENDING")
        self.assertEqual(first.delivery_attempts, 1)
        self.restart()
        self.assertFalse(self.workflow.run_once())
        self.assertEqual(self.run_step(after=2).delivery_http_status, 503)
        end = self.run_step(after=5)
        self.assertEqual(end.delivery_status, "DELIVERED")
        self.assertEqual(end.delivery_attempts, 3)
        for call in self.receiver.post.call_args_list:
            self.assertEqual(call.kwargs["json"], confirmed)
            self.assertFalse(call.kwargs["allow_redirects"])
        self.upstream.modify_price.assert_called_once()

    def test_non_retryable_callback_error_preserves_execution_result(self):
        self.receiver.post.return_value = response(401)
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        self.run_step(after=2)
        state = self.run_step()
        self.assertEqual(state.outcome["status"], "CONFIRMED")
        self.assertEqual(state.delivery_status, "FAILED")
        self.assertEqual(state.delivery_http_status, 401)
        self.now += 60
        self.assertFalse(self.workflow.run_once())
        self.receiver.post.assert_called_once()
        self.upstream.modify_price.assert_called_once()

    def test_exhausted_precheck_closes_execution_across_restart(self):
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.workflow.enqueue(self.task)
        for delay in (0, 2, 5, 10):
            state = self.run_step(delay)
        self.assertEqual(state.outcome["status"], "FAILED")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.restart()
        self.upstream.get_item.side_effect = None
        record = self.pricing.store.get(self.access.client_id, self.task.request_id)
        self.assertEqual(record.status, "FAILED")
        self.assertFalse(record.retry_precheck)
        replay = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(replay["data"]["execution_status"], "FAILED")
        self.assertFalse(replay["retryable"])
        self.assertEqual(self.upstream.get_item.call_count, 4)
        self.upstream.modify_price.assert_not_called()
        self.pricing.update_price(self.access, **asdict(replace(self.task, request_id="new")), dry_run=False)
        self.upstream.modify_price.assert_called_once()

    def test_aliases_and_decimal_formats_reuse_task_but_sku_is_exact(self):
        first = replace(self.task, marketplace="UK", new_price="042.990", expected_current_price="049.990")
        canonical = replace(first, marketplace="GB", new_price="42.99", expected_current_price="49.99")
        self.workflow.enqueue(first)
        self.restart()
        self.assertEqual(self.workflow.enqueue(canonical).task, canonical)
        for change in (dict(seller_sku="demo-sku"), dict(new_price="43"), dict(expected_current_price="48")):
            with self.assertRaises(ValueError):
                self.workflow.enqueue(replace(first, **change))

    def test_disabled_delivery_finishes_and_leaves_prior_pending_work_alone(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        self.run_step(after=2)
        offline = PricingWorkflow(self.pricing, self.access, None, clock=lambda: self.now)
        offline.enqueue(replace(self.task, request_id="z"))
        self.assertTrue(offline.run_once())
        self.assertEqual(offline.get("z").delivery_status, "DISABLED")
        self.assertFalse(offline.run_once())
        self.assertEqual(offline.get(self.task.request_id).delivery_status, "PENDING")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")

    def test_failed_task_write_rolls_back_execution_and_audit(self):
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.workflow.enqueue(self.task)
        for delay in (0, 2, 5):
            self.run_step(delay)
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("""CREATE TRIGGER stop_save BEFORE UPDATE ON pricing_tasks
                          BEGIN SELECT RAISE(ABORT, 'simulated failure'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                self.run_step(10)
            self.assertEqual(db.execute("SELECT status, retry_precheck FROM executions").fetchone(), ("PRECHECK", 1))
            self.assertIsNone(db.execute("SELECT 1 FROM execution_events WHERE status='FAILED'").fetchone())
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
        self.receiver.post.assert_not_called()

    def test_mcp_claim_between_timeout_and_final_save_wins(self):
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.workflow.enqueue(self.task)
        for delay in (0, 2, 5):
            self.run_step(delay)
        save = self.workflow.store.save

        def race(state, **kwargs):
            if kwargs.get("exhausted"):
                self.upstream.get_item.side_effect = None
                self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
            return save(state, **kwargs)

        with patch.object(self.workflow.store, "save", race):
            self.assertIsNone(self.run_step(10).outcome)
        self.assertIsNone(self.run_step(0.25).outcome)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.receiver.post.assert_not_called()
        self.upstream.modify_price.assert_called_once()

    def test_busy_exhaustion_closes_only_waiting_request(self):
        other = replace(self.task, request_id="other")
        self.pricing.update_price(self.access, **asdict(other), dry_run=False)
        self.workflow.enqueue(self.task)
        for delay in (0, 2, 5, 10):
            state = self.run_step(delay)
        self.assertEqual(state.outcome["status"], "FAILED")
        self.assertEqual(self.pricing.store.get(self.access.client_id, "other").status, "SUBMITTED")
        replay = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(replay["data"]["execution_status"], "FAILED")
        self.upstream.modify_price.assert_called_once()

    def test_legacy_task_and_core_share_fingerprint(self):
        legacy = replace(self.task, marketplace="UK", new_price="042.990", expected_current_price="049.990")
        canonical = replace(legacy, marketplace="GB", new_price="42.99", expected_current_price="49.99")
        access = replace(self.access, allowed_marketplaces=frozenset({"GB"}))
        worker = PricingWorkflow(self.pricing, access, clock=lambda: self.now)
        worker.enqueue(canonical)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE pricing_tasks SET task = ?", (json.dumps(asdict(legacy)),))
        self.assertEqual(worker.enqueue(canonical).task, legacy)
        self.pricing.update_price(access, **asdict(canonical), dry_run=False)
        self.assertTrue(worker.run_once())
        self.assertIsNone(worker.get(legacy.request_id).outcome)
        self.upstream.modify_price.assert_called_once()

    def test_legacy_failed_outcome_blocks_mcp_replay(self):
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.workflow.enqueue(self.task)
        self.run_step()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE pricing_tasks SET outcome = ?, next_attempt_at = NULL, delivery_status = 'DELIVERED'",
                       (json.dumps({"status": "FAILED", "code": "UPSTREAM_READ_FAILED", "message": "timeout"}),))
        self.restart()
        self.upstream.get_item.side_effect = None
        replay = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(replay["data"]["execution_status"], "FAILED")
        self.upstream.modify_price.assert_not_called()
