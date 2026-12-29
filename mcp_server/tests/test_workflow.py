import json
import pymysql
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from threading import Barrier, Event
from unittest.mock import Mock, patch

import requests

from dbcase import MySQLTestCase
from integrations.result_http import ResultHttpClient
from integrations.sp_http import SpHttpClient, UpstreamError
from pricing.operations import TaskAdmin
from pricing.service import ClientAccess, PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow, WorkflowPolicy
from pricing.workflow_store import PricingTask
from pricing.db.tx import tx
from test_update import quote


def response(status: int) -> requests.Response:
    reply = requests.Response()
    reply.status_code = status
    reply._content_consumed = True
    return reply


class WorkflowCase(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.now = 100.0
        self.upstream = Mock(spec=SpHttpClient)
        self.upstream.get_item.return_value = quote("49.99")
        self.upstream.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
        self.receiver = Mock(spec=requests.Session)
        self.receiver.post.return_value = response(204)
        # Keep legacy recovery fixtures on an explicit custom schedule.
        self.policy = WorkflowPolicy(verification_delays=(2, 5, 10), verification_timeout=60.0)
        self.access = ClientAccess("offline-platform", True, True, frozenset({"H4-A1"}), frozenset({"FR"}))
        self.task = PricingTask(
            request_id="test-request", shop="H4-A1", seller_sku="DEMO-SKU", marketplace="FR",
            approval_id="approval-1", operator_id="operator-1", new_price="42.99",
        )
        self.restart()

    def restart(self):
        self.pricing = PricingService(self.upstream, self.execution_store(), clock=lambda: self.now)
        self.pricing.store.recover_on_start()
        client = ResultHttpClient("http://receiver.invalid/mocked-results", session=self.receiver)
        self.workflow = PricingWorkflow(self.pricing, self.access, client, policy=self.policy, clock=lambda: self.now)

    def run_step(self, after=0):
        self.now += after
        self.assertTrue(self.workflow.run_once())
        return self.workflow.get(self.task.request_id)

    @staticmethod
    def legacy_unresolved():
        """旧版本留下的未决任务：结论为 UNKNOWN，商品仍被占用，只能人工释放。"""
        return patch.object(ExecutionStore, "release_unresolved", lambda *args, **kwargs: "FREE")


class WorkflowTests(WorkflowCase):
    def test_conflicting_entries_race_for_same_request(self):
        barrier = Barrier(2)

        def enqueue():
            barrier.wait(timeout=5)
            try:
                self.workflow.enqueue(self.task)
            except ValueError as error:
                self.assertIn("已用于其他", str(error))
                return False
            return True

        with ThreadPoolExecutor(1) as pool:
            queued = pool.submit(enqueue)
            barrier.wait(timeout=5)
            other = replace(self.task, new_price="39.99")
            result = self.pricing.update_price(self.access, **asdict(other), dry_run=False)
            if queued.result():
                self.assertEqual(result["code"], "REQUEST_ID_CONFLICT")
                self.assertIsNone(self.run_step().outcome)
                expected = self.task.new_price
            else:
                self.assertEqual(result["code"], "PRICE_UPDATE_SUBMITTED")
                self.assertIsNone(self.workflow.get(self.task.request_id))
                expected = other.new_price
        self.upstream.modify_price.assert_called_once()
        self.assertEqual(str(self.upstream.modify_price.call_args.args[1]), expected)

    def test_queue_rejects_conflicting_mcp_before_precheck(self):
        self.workflow.enqueue(self.task)
        self.restart()
        for change in ({"new_price": "39.99"}, {"approval_id": "different"}, {"seller_sku": "other"}):
            result = self.pricing.update_price(self.access, **asdict(replace(self.task, **change)), dry_run=False)
            self.assertEqual(result["code"], "REQUEST_ID_CONFLICT")
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()
        self.assertIsNone(self.run_step().outcome)
        self.upstream.get_item.return_value = quote("42.99")
        self.run_step(2)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_called_once()
        self.assertEqual(str(self.upstream.modify_price.call_args.args[1]), "42.99")
        self.receiver.post.assert_called_once()
        self.assertEqual(self.receiver.post.call_args.kwargs["json"]["status"], "SUCCESS")

    def test_mcp_rejects_conflicting_enqueue_before_callback(self):
        self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.restart()
        with self.assertRaisesRegex(ValueError, "已用于其他"):
            self.workflow.enqueue(replace(self.task, new_price="39.99"))
        self.assertIsNone(self.workflow.get(self.task.request_id))
        self.assertFalse(self.workflow.run_once())
        self.receiver.post.assert_not_called()
        self.workflow.enqueue(replace(self.task, new_price="042.990"))
        self.assertIsNone(self.run_step().outcome)
        self.upstream.modify_price.assert_called_once()

    def test_request_owner_across_entries(self):
        other = replace(self.access, client_id="other")
        self.workflow.enqueue(self.task)
        self.restart()
        result = self.pricing.update_price(other, **asdict(self.task), dry_run=False)
        self.assertEqual(result["code"], "REQUEST_ID_CONFLICT")
        self.upstream.get_item.assert_not_called()
        with self.assertRaises(ValueError):
            PricingWorkflow(self.pricing, other).enqueue(self.task)
        self.run_step()
        self.upstream.modify_price.assert_called_once()

    def test_execution_reserves_id_before_queue(self):
        self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        other = replace(self.access, client_id="other")
        with self.assertRaises(ValueError):
            PricingWorkflow(self.pricing, other).enqueue(self.task)
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.modify_price.assert_called_once()

    def test_concurrent_request_owners(self):
        barrier = Barrier(2)
        def enqueue(client):
            flow = PricingWorkflow(self.pricing, replace(self.access, client_id=client))
            barrier.wait(timeout=5)
            try:
                flow.enqueue(self.task)
            except ValueError:
                return False
            return True

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sum(pool.map(enqueue, ["a", "b"])), 1)

    def _concurrent_replay(self):
        barrier = Barrier(12)

        def replay(index):
            barrier.wait(timeout=5)
            if index % 2:
                self.workflow.enqueue(self.task)
            else:
                self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)

        with ThreadPoolExecutor(12) as pool:
            list(pool.map(replay, range(12)))

    def test_double_precheck_write_failure_then_concurrent_replay(self):
        self.workflow.enqueue(self.task)
        with patch.object(self.pricing.store, "put_result", side_effect=pymysql.err.OperationalError()) as writes:
            self.run_step()
        self.assertEqual(writes.call_count, 2)
        self.upstream.modify_price.assert_not_called()
        self._concurrent_replay()
        self.run_step(2)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_exception_after_post_and_failed_unknown_write_resumes_readback(self):
        self.workflow.enqueue(self.task)
        self.upstream.modify_price.side_effect = RuntimeError("decoder failed")
        with self._fail_transition("UNKNOWN"):
            self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        self.run_step(2)
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_terminal_execution_recovers_after_outcome_write_failures(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        save = self.workflow.store.save

        def fail_outcome(state, **kwargs):
            if state.outcome:
                raise pymysql.err.OperationalError("outcome unavailable")
            return save(state, **kwargs)

        with patch.object(self.workflow.store, "save", fail_outcome):
            for delay in (2, 2, 5, 10):
                state = self.run_step(delay)
        self.assertIsNone(state.next_attempt_at)
        self.restart()
        self._concurrent_replay()
        self.assertEqual(self.run_step().outcome["status"], "CONFIRMED")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()

    def test_mcp_confirmed_isolated_receipt_recovers_without_restart(self):
        self._isolate_receipt()
        self._concurrent_replay()
        self.upstream.get_item.return_value = quote("42.99")
        self.pricing.get_price(self.access, shop=self.task.shop, seller_sku=self.task.seller_sku,
                               marketplace=self.task.marketplace, request_id=self.task.request_id)
        self.assertEqual(self.run_step(60).outcome["status"], "CONFIRMED")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()

    def test_isolated_final_results_reuse_receipts_without_another_listing_call(self):
        for status, response_body in (
            ("NO_CHANGE", None),
            ("REJECTED", {"status": "INVALID"}),
            ("FAILED", UpstreamError("unauthorized", http_status=401, known_not_submitted=True)),
        ):
            with self.subTest(status=status):
                self.task = replace(self.task, request_id=status, approval_id="approval-" + status)
                self.upstream.get_item.return_value = quote("42.99" if status == "NO_CHANGE" else "49.99")
                self.upstream.modify_price.side_effect = [response_body]
                self.workflow.enqueue(self.task)
                with patch.object(self.workflow.store, "save", side_effect=pymysql.err.OperationalError()):
                    for delay in (0, 2, 5, 10):
                        self.run_step(delay)
                self.restart()
                self.assertEqual(self.run_step().outcome["status"], status)
                self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual(self.upstream.get_item.call_count, 3)
        self.assertEqual(self.upstream.modify_price.call_count, 2)

    def test_receipt_write_outage_recovers_in_same_process(self):
        self._isolate_receipt()
        self.upstream.get_item.return_value = quote("42.99")
        state = self.run_step(60)
        self.assertEqual((state.outcome, state.submission_t0), (None, 100))
        self.assertEqual(self.run_step().outcome["status"], "CONFIRMED")
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_called_once()

    def test_recovered_task_gets_fresh_fault_budget(self):
        self._isolate_receipt()
        self.restart()
        with patch.object(self.workflow.store, "save", side_effect=pymysql.err.OperationalError()):
            for delay, expected in ((0, 2), (2, 5), (5, 10)):
                self.assertEqual(self.run_step(delay).next_attempt_at, self.now + expected)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertIsNone(self.run_step(10).outcome)
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_storage_recovery_after_deadline_reads_once_before_concluding(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        with patch.object(self.workflow.store, "begin_verify", side_effect=pymysql.err.OperationalError()):
            for delay in (2, 2, 5, 10):
                state = self.run_step(delay)
        self.assertIsNone(state.next_attempt_at)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(120).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_successful_step_resets_consecutive_storage_errors(self):
        self.workflow.enqueue(self.task)
        with patch.object(self.workflow.store, "save", side_effect=pymysql.err.OperationalError()):
            self.run_step()
        self.run_step(2)
        with patch.object(self.workflow.store, "save", side_effect=pymysql.err.OperationalError()):
            self.assertEqual(self.run_step(2).next_attempt_at, self.now + 2)
        self.upstream.modify_price.assert_called_once()

    def test_delivery_write_outage_restarts_only_original_callback(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        original = self.run_step(2).outcome
        with patch.object(self.workflow.store, "save", side_effect=pymysql.err.OperationalError()):
            for delay in (0, 2, 5, 10):
                state = self.run_step(delay)
        self.assertIsNone(state.next_attempt_at)
        self.receiver.post.assert_called_once()
        self.restart()
        self._concurrent_replay()
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual([c.kwargs["json"] for c in self.receiver.post.call_args_list],
                         [{**original, "status": "SUCCESS"}] * 2)
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()

    def _fail_transition(self, status):
        save = self.pricing.store.put_result

        def fail(*args, **kwargs):
            if args[3] == status:
                raise pymysql.err.OperationalError("simulated write failure")
            return save(*args, **kwargs)

        return patch.object(self.pricing.store, "put_result", fail)

    def _assert_restart_continues_readback(self):
        self.now += 120
        self.restart()
        self.upstream.get_item.return_value = quote("42.99")
        for delay in (0, 2, 2):
            state = self.run_step(delay)
            if state.outcome:
                break
        self.assertEqual((state.outcome["status"], state.verification_attempts), ("CONFIRMED", 1))
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.restart()
        self.workflow.enqueue(self.task)
        self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertFalse(self.workflow.run_once())
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()

    def _isolate_receipt(self):
        self.workflow.enqueue(self.task)
        with self._fail_transition("SUBMITTED"):
            for delay in (0, 2, 5, 10):
                state = self.run_step(delay)
        self.assertIsNone(state.next_attempt_at)
        self.assertIsNone(state.outcome)

    def test_isolated_receipt_restart_continues_readback(self):
        self._isolate_receipt()
        self._assert_restart_continues_readback()

    def test_corrupt_isolated_receipt_stays_isolated(self):
        self._isolate_receipt()
        self.direct("UPDATE pricing_tasks SET task='broken'")
        self.restart()
        self.assertFalse(self.workflow.run_once())
        self.upstream.modify_price.assert_called_once()
        self.upstream.get_item.assert_called_once()
        self.receiver.post.assert_not_called()

    def test_legacy_deadline_during_submitting_is_not_a_p3_timeout(self):
        self.workflow.enqueue(self.task)
        with self._fail_transition("SUBMITTED"):
            self.run_step()
        self.direct("UPDATE pricing_tasks SET verification_deadline=%s", (self.now + 60,))
        self._assert_restart_continues_readback()

    def test_pending_submission_restart_continues_readback(self):
        self.workflow.enqueue(self.task)

        def accepted(*args, **kwargs):
            self.run_step()
            return {"status": "ACCEPTED", "submissionId": "s1"}

        self.upstream.modify_price.side_effect = accepted
        with self._fail_transition("SUBMITTED"), self.assertRaises(pymysql.err.OperationalError):
            self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self._assert_restart_continues_readback()

    def test_orphan_precheck_retries_without_restart(self):
        self.workflow.enqueue(self.task)
        with self._fail_transition("SUBMITTING"):
            self.run_step()
        self.upstream.modify_price.assert_not_called()
        state = self.run_step(2)
        self.assertIsNotNone(state.verification_deadline)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_active_mcp_precheck_outlasts_retry_budget(self):
        started, release = Event(), Event()

        def precheck(*args, **kwargs):
            started.set()
            self.assertTrue(release.wait(5))
            return quote("49.99")

        self.upstream.get_item.side_effect = precheck
        with ThreadPoolExecutor(1) as pool:
            owner = pool.submit(self.pricing.update_price, self.access, **asdict(self.task), dry_run=False)
            try:
                self.assertTrue(started.wait(5))
                self.workflow.enqueue(self.task)
                for delay in (0, 2, 5, 10):
                    self.assertIsNone(self.run_step(delay).outcome)
                self.receiver.post.assert_not_called()
            finally:
                release.set()
            self.assertEqual(owner.result()["data"]["execution_status"], "SUBMITTED")
        self.upstream.get_item.side_effect = None
        self.upstream.get_item.return_value = quote("42.99")
        self.assertIsNone(self.run_step(10).outcome)
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_accepted_receipt_write_failure_still_verifies(self):
        self._verify_after_write_failures(1)

    def test_receipt_write_recovers_on_next_worker_step(self):
        self._verify_after_write_failures(2)

    def _verify_after_write_failures(self, count):
        self.workflow.enqueue(self.task)
        save = self.pricing.store.put_result
        failures = []

        def interrupt_write(*args, **kwargs):
            if args[3] == "SUBMITTED" and len(failures) < count:
                failures.append(True)
                raise pymysql.err.OperationalError("temporary write failure")
            return save(*args, **kwargs)

        with patch.object(self.pricing.store, "put_result", interrupt_write):
            self.run_step()
        self.assertEqual(len(failures), count)
        self.upstream.get_item.return_value = quote("42.99")
        for _ in range(3):
            state = self.run_step(2)
            if state.outcome:
                break
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.assertEqual(state.outcome["status"], "CONFIRMED")
        self.restart()
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_called_once()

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

    def test_restart_after_submitting_keeps_occupancy_without_another_post(self):
        # A process exit bypasses ordinary Exception handlers, unlike a recoverable IO interruption.
        self.upstream.modify_price.side_effect = SystemExit("simulated process stop")
        self.workflow.enqueue(self.task)
        with self.assertRaises(SystemExit):
            self.workflow.run_once()
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTING")
        self.restart()
        state = self.run_step()
        # 提交时刻随进程丢失：从现在起回查，不再次提交。
        self.assertEqual((state.outcome, state.verification_deadline), (None, 160))
        self.assertEqual(self.direct("SELECT occupied FROM executions")[0][0], 1)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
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
        scheduled = self.run_step(after=0.25)
        self.assertEqual(scheduled.submission_t0, 102)
        self.assertEqual(scheduled.verification_deadline, 102 + self.policy.verification_timeout)
        self.assertEqual(self.run_step(after=2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_deadline_survives_restart_and_does_not_report_precheck_as_actual_price(self):
        self.policy = replace(self.policy, verification_timeout=1.0)
        self.restart()
        self.workflow.enqueue(self.task)
        self.run_step()
        self.restart()
        self.assertFalse(self.workflow.run_once())  # 未到期时重启不延长窗口
        outcome = self.run_step(after=1).outcome
        self.assertEqual(outcome["status"], "UNKNOWN")
        self.assertEqual(outcome["code"], "PRICE_VERIFICATION_TIMEOUT")
        self.assertIsNone(outcome["actual_price"])
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTED")
        self.upstream.get_item.assert_called_once()
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")

    def test_timeout_uses_last_actual_quote_and_retains_unresolved_execution(self):
        self.policy = replace(self.policy, verification_timeout=8.0)
        self.restart()
        self.upstream.get_item.side_effect = [quote("49.99"), quote("41.99", "GBP"), UpstreamError("read timeout")]
        self.workflow.enqueue(self.task)
        self.run_step()
        self.assertIsNone(self.run_step(after=2).outcome)
        self.assertIsNone(self.run_step(after=2).outcome)
        outcome = self.run_step(after=4).outcome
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
        self.assertEqual(body["status"], "FAILED")
        self.assertEqual(body["rejection_reasons"], [{"code": "LIMIT", "message": "price limit"}])

    def test_known_rejection_and_failure_finish_without_verification(self):
        for result, status, code in (
            ({"status": "INVALID"}, "REJECTED", "PRICE_UPDATE_REJECTED"),
            (UpstreamError("rejected service credential", http_status=401, known_not_submitted=True),
             "FAILED", "UPSTREAM_AUTH_FAILED"),
        ):
            with self.subTest(status=status):
                self.upstream.modify_price.side_effect = [result]
                self.task = replace(self.task, request_id=status, approval_id="approval-" + status)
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
            self.assertEqual(call.kwargs["json"], {**confirmed, "status": "SUCCESS"})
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

    def test_timeout_is_reported_as_failed_and_resent_unchanged(self):
        self.workflow.enqueue(self.task)
        for wait in (0, 2, 5, 10, 43):
            state = self.run_step(wait)
        self.assertEqual(state.outcome["status"], "UNKNOWN")
        self.receiver.post.return_value = response(400)
        self.assertEqual(self.run_step().delivery_status, "FAILED")
        TaskAdmin(self.pricing, self.access, can_resend=True, clock=lambda: self.now).resend(self.task.request_id, "ops")
        self.receiver.post.return_value = response(204)
        state = self.run_step()
        self.assertEqual((state.delivery_status, state.outcome["status"]), ("DELIVERED", "UNKNOWN"))
        first, resent = [call.kwargs["json"] for call in self.receiver.post.call_args_list]
        self.assertEqual((first["status"], first["code"]), ("FAILED", "PRICE_VERIFICATION_TIMEOUT"))
        self.assertEqual(first, {**state.outcome, "status": "FAILED"})
        self.assertEqual(resent, first)
        self.upstream.modify_price.assert_called_once()

    def isolate(self, method, error=ValueError("bug")):
        with patch.object(self.pricing, method, side_effect=error):
            self.workflow.run_once()

    def test_isolated_before_submission_fails_and_frees_listing(self):
        self.workflow.enqueue(self.task)
        self.isolate("update_price")
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
        self.now += 31
        self.workflow.run_once()
        state = self.workflow.get(self.task.request_id)
        self.assertEqual((state.outcome["status"], state.outcome["code"]), ("FAILED", "INTERNAL_ERROR"))
        self.assertEqual(state.outcome["message"], "内部处理异常，请核对现价后再调价")
        self.assertEqual(state.delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_not_called()
        # 同编号重放只返回已报告的失败，不会再触发改价；换新编号可以正常提交。
        replay = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(replay["code"], "INTERNAL_ERROR")
        fresh = self.pricing.update_price(
            self.access, **asdict(replace(self.task, request_id="fresh", approval_id="approval-2")), dry_run=False)
        self.assertEqual(fresh["code"], "PRICE_UPDATE_SUBMITTED")
        self.upstream.modify_price.assert_called_once()

    def test_isolated_after_submission_releases_without_resubmitting(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.now += 2
        self.isolate("observe")
        self.now += 31
        self.workflow.run_once()
        outcome = self.workflow.get(self.task.request_id).outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("UNKNOWN", "INTERNAL_ERROR"))
        self.assertEqual(outcome["amazon_submission_id"], "s1")
        self.assertIsNone(self.pricing.store.listing_hold(self.task.normalized()[1], self.now, 60))
        self.assertEqual(self.direct("SELECT consumption, pending FROM approval_executions"), (("CONSUMED", 0),))
        self.upstream.modify_price.assert_called_once()

    def test_isolated_with_an_interrupted_precheck_frees_the_listing(self):
        """预查占用商品后出错，且释放占用也失败：收尾时一并关闭。"""
        self.workflow.enqueue(self.task)
        with patch.object(self.pricing.store, "put_result", side_effect=ValueError("bug")):
            self.workflow.run_once()
        self.assertEqual(self.direct("SELECT status, occupied FROM executions"), (("PRECHECK", 1),))
        self.now += 31
        self.workflow.run_once()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["code"], "INTERNAL_ERROR")
        self.assertEqual(self.direct("SELECT status, occupied, retry_precheck FROM executions"), (("FAILED", 0, 0),))
        self.assertEqual(self.direct("SELECT consumption, pending FROM approval_executions"), (("AVAILABLE", 0),))
        self.upstream.modify_price.assert_not_called()

    def test_isolated_with_an_unsaved_receipt_keeps_the_submission(self):
        self.workflow.enqueue(self.task)
        with patch.object(self.pricing.store, "save_receipt", side_effect=ValueError("bug")):
            self.workflow.run_once()
        self.assertEqual(self.direct("SELECT status, occupied FROM executions"), (("SUBMITTING", 1),))
        self.now += 31
        self.workflow.run_once()
        outcome = self.workflow.get(self.task.request_id).outcome
        self.assertEqual((outcome["status"], outcome["code"], outcome["amazon_submission_id"]),
                         ("UNKNOWN", "INTERNAL_ERROR", "s1"))
        self.assertEqual(self.direct("SELECT status, occupied FROM executions"), (("SUBMITTED", 0),))
        self.upstream.modify_price.assert_called_once()

    def test_one_failing_conclusion_does_not_block_the_others(self):
        other = replace(self.task, request_id="z-other", seller_sku="other", approval_id="approval-2")
        for task in (self.task, other):
            self.workflow.enqueue(task)
        self.isolate("update_price")
        self.isolate("update_price")
        read = self.pricing.store.get

        def broken(client_id, request_id):
            if request_id == self.task.request_id:
                raise ValueError("bug")
            return read(client_id, request_id)

        with patch.object(self.pricing.store, "get", side_effect=broken), \
                self.assertLogs("pricing.workflow", "CRITICAL") as logs:
            for _ in range(3):
                self.now += 31
                self.workflow.run_once()
        self.assertEqual(len(logs.output), 1)  # 每条任务只告警一次
        self.assertIn(self.task.request_id, logs.output[0])
        self.assertEqual(self.workflow.get(other.request_id).outcome["code"], "INTERNAL_ERROR")
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
        self.now += 31
        self.workflow.run_once()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["code"], "INTERNAL_ERROR")

    def test_precheck_70001_retries_then_fails_without_submitting(self):
        self.upstream.get_item.side_effect = UpstreamError("x", http_status=200, server_code=70001)
        self.workflow.enqueue(self.task)
        for wait in (0, 2, 5):
            self.assertIsNone(self.run_step(wait).outcome)
        state = self.run_step(10)
        self.assertEqual((state.outcome["status"], state.outcome["code"]), ("FAILED", "UPSTREAM_READ_FAILED"))
        self.upstream.modify_price.assert_not_called()

    def test_amazon_rejection_by_code_ends_at_once_with_reasons(self):
        self.upstream.modify_price.side_effect = UpstreamError("x", http_status=200, server_code=70001, data={
            "http_status": 400, "issues": [{"severity": "ERROR", "code": "90117", "message": "invalid price"}]})
        self.workflow.enqueue(self.task)
        self.run_step()
        outcome = self.run_step().outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("REJECTED", "PRICE_UPDATE_REJECTED"))
        self.assertEqual(outcome["rejection_reasons"], [{"code": "90117", "message": "invalid price"}])
        self.upstream.modify_price.assert_called_once()

    def test_accepted_with_errors_is_verified_with_its_submission_id(self):
        self.upstream.modify_price.side_effect = UpstreamError("x", http_status=200, server_code=70001, data={
            "http_status": 200, "status": "ACCEPTED", "submissionId": "s1", "issues": [{"severity": "ERROR"}]})
        self.workflow.enqueue(self.task)
        self.assertIsNone(self.run_step().outcome)
        self.upstream.get_item.return_value = quote("42.99")
        outcome = self.run_step(2).outcome
        self.assertEqual((outcome["status"], outcome["amazon_submission_id"]), ("CONFIRMED", "s1"))
        self.upstream.modify_price.assert_called_once()

    def test_confirmed_not_sent_code_fails_and_frees_the_approval(self):
        self.upstream.modify_price.side_effect = UpstreamError("x", http_status=200, server_code=20001)
        self.workflow.enqueue(self.task)
        with patch("pricing.upstream_codes.CONFIRMED_NOT_SENT", frozenset({20001})):
            self.run_step()
            outcome = self.run_step().outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("FAILED", "UPSTREAM_AUTH_FAILED"))
        self.assertEqual(self.direct("SELECT consumption, pending FROM approval_executions"), (("AVAILABLE", 0),))
        self.upstream.modify_price.assert_called_once()

    def test_failed_task_write_rolls_back_execution_and_audit(self):
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.workflow.enqueue(self.task)
        for delay in (0, 2, 5):
            self.run_step(delay)
        self.direct("""CREATE TRIGGER stop_save BEFORE UPDATE ON pricing_tasks FOR EACH ROW
                       FOLLOWS invalidate_work_claim SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'simulated failure'""")
        self.addCleanup(self.direct, "DROP TRIGGER IF EXISTS stop_save")
        with self.assertRaises(pymysql.MySQLError):
            self.run_step(10)
        self.assertEqual(tuple(self.direct("SELECT status, retry_precheck FROM executions")[0]), ("PRECHECK", 1))
        self.assertEqual(self.direct("SELECT 1 FROM execution_events WHERE status='FAILED'"), ())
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
        # The direct MCP owner is waited for inside its verification window, then reported as locked.
        self.assertIsNone(self.run_step().outcome)
        state = self.run_step(self.policy.verification_timeout + 1)
        self.assertEqual((state.outcome["status"], state.outcome["code"]), ("FAILED", "LISTING_LOCKED"))
        self.assertEqual(state.submission_attempts, 0)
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
        self.direct("UPDATE pricing_tasks SET task = %s", (json.dumps(asdict(legacy)),))
        self.assertEqual(worker.enqueue(canonical).task, legacy)
        self.pricing.update_price(access, **asdict(canonical), dry_run=False)
        self.assertTrue(worker.run_once())
        self.assertIsNone(worker.get(legacy.request_id).outcome)
        self.upstream.modify_price.assert_called_once()

    def test_legacy_failed_outcome_blocks_mcp_replay(self):
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.workflow.enqueue(self.task)
        self.run_step()
        self.direct("UPDATE pricing_tasks SET outcome = %s, next_attempt_at = NULL, delivery_status = 'DELIVERED'",
                    (json.dumps({"status": "FAILED", "code": "UPSTREAM_READ_FAILED", "message": "timeout"}),))
        self.restart()
        self.upstream.get_item.side_effect = None
        replay = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(replay["data"]["execution_status"], "FAILED")
        self.upstream.modify_price.assert_not_called()
