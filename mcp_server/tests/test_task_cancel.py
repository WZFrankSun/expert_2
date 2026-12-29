"""Cancellation and submission must have exactly one winner."""

import io
import json
import os
import pymysql
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from dataclasses import asdict, replace
from threading import Event
from unittest.mock import patch

from integrations.sp_http import UpstreamError
from mcp_server.admin import main
from pricing.approval import review_inventory
from pricing.operations import TaskAdmin
from pricing.db.tx import tx
from pricing.db.errors import DatabaseUnavailable
from test_workflow import WorkflowCase, quote, response


class SystemCancelTests(WorkflowCase):
    """等待到期时由系统取消还没提交的任务；取消之后绝不能再改价。"""

    def advance(self, seconds=60):
        for _ in range(int(seconds)):
            self.now += 1
            self.workflow.run_once()

    def cancel(self, request_id="test-request"):
        return self.workflow.cancel_unsent(request_id)

    def test_queued_task_is_cancelled_without_price_change(self):
        self.workflow.enqueue(self.task)
        outcome = self.cancel().outcome
        self.assertEqual((outcome["status"], outcome["code"], outcome["message"], outcome["cancelled_by"]),
                         ("CANCELLED", "CANCELLED_BEFORE_SUBMISSION", "规定时间内未能提交，没有改价，请重新发起", "SYSTEM"))
        self.advance()
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()

    def test_task_waiting_for_same_listing_reports_previous_change(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.workflow.enqueue(replace(self.task, request_id="second", approval_id="approval-2"))
        self.workflow.run_once()
        self.assertEqual(self.cancel("second").outcome["message"], "同商品上一次改价仍在处理，本次没有改价，请稍后重新发起")
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
        self.upstream.get_item.return_value = quote("42.99")
        self.advance(5)
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_claimed_precheck_cannot_submit_after_cancel(self):
        def slow(*args, **kwargs):
            self.assertEqual(self.cancel().outcome["message"], "规定时间内未能提交，没有改价，请重新发起")
            return quote("49.99")

        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = slow
        self.workflow.run_once()
        self.upstream.get_item.side_effect = None
        self.advance()
        self.upstream.modify_price.assert_not_called()

    def test_isolated_task_is_cancelled_and_never_resumed(self):
        self.workflow.enqueue(self.task)
        with patch.object(self.workflow, "_submit", side_effect=DatabaseUnavailable("down")):
            self.advance(20)
        self.assertIsNone(self.workflow.get(self.task.request_id).next_attempt_at)
        self.assertEqual(self.cancel().outcome["status"], "CANCELLED")
        self.advance()
        self.upstream.modify_price.assert_not_called()

    def test_submitted_task_is_not_cancelled(self):
        def post(*args, **kwargs):
            self.assertIsNone(self.cancel())  # 改价请求正在发出
            return {"status": "ACCEPTED", "submissionId": "s1"}

        self.workflow.enqueue(self.task)
        self.upstream.modify_price.side_effect = post
        self.run_step()
        self.assertIsNone(self.cancel())
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")

    def test_finished_task_returns_saved_outcome(self):
        self.upstream.get_item.return_value = quote("42.99")
        self.workflow.enqueue(self.task)
        self.run_step()
        self.assertEqual(self.cancel().outcome["code"], "PRICE_ALREADY_AT_TARGET")

    def test_system_cancel_is_not_posted(self):
        self.workflow.enqueue(self.task)
        self.assertEqual(self.cancel().delivery_status, "DISABLED")
        self.advance()
        self.receiver.post.assert_not_called()

    def test_storage_failure_is_not_reported_as_cancelled(self):
        self.workflow.enqueue(self.task)
        with patch("pricing.control_store.build_cancelled", side_effect=pymysql.err.OperationalError(2013, "lost")), \
                self.assertRaises(pymysql.err.OperationalError):
            self.cancel()
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)

    def test_operator_cannot_use_the_system_name(self):
        with self.assertRaisesRegex(ValueError, "SYSTEM"):
            TaskAdmin(self.pricing, self.access).cancel([self.task.request_id], "SYSTEM", "withdraw")


class CancelTests(WorkflowCase):
    def admin(self, enabled=True, **access):
        return TaskAdmin(self.pricing, replace(self.access, **access), can_resend=enabled, clock=lambda: self.now)

    def cancel(self, *ids):
        return self.admin().cancel(list(ids) or [self.task.request_id], "ops", "withdraw")

    def submit(self):
        return self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)

    def cli(self, *ids):
        env = {
            "MCP_ENABLED": "false", "WORKFLOW_ENABLED": "true", **self.db_env(),
            "SP_BASE_URL": "http://example.invalid", "SP_API_KEY": "test-key", "MCP_CLIENT_ID": self.access.client_id,
            "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true", "MCP_ALLOWED_SHOPS": "H4-A1",
            "MCP_ALLOWED_MARKETPLACES": "FR",
        }
        with patch.dict(os.environ, env, clear=True), redirect_stdout(io.StringIO()) as out:
            rc = main(["cancel", *ids, "--operator", "ops", "--reason", "withdraw"])
        return rc, json.loads(out.getvalue())

    def test_cancel_vs_submit(self):
        entered, release = Event(), Event()

        def slow(*args):
            entered.set()
            self.assertTrue(release.wait(10))
            return quote("49.99")

        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = slow
        with ThreadPoolExecutor(1) as pool:
            worker = pool.submit(self.workflow.run_once)
            try:
                self.assertTrue(entered.wait(5))
                self.assertEqual(self.submit()["data"]["execution_status"], "PRECHECK")
                rc, rows = self.cli(self.task.request_id)
                self.assertEqual(rc, 0)
                self.assertEqual(rows[0]["operation_result"], "CANCELLED")
            finally:
                release.set()
            self.assertTrue(worker.result())
        self.assertEqual(self.submit()["data"]["execution_status"], "CANCELLED")
        self.upstream.modify_price.assert_not_called()
        self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "DISABLED")
        with tx(self.pool) as db:
            self.assertEqual(review_inventory(db), [])

    def test_mcp_precheck_loses_to_cancel(self):
        def slow(*args):
            self.assertEqual(self.cancel()[0]["operation_result"], "CANCELLED")
            return quote("49.99")

        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = slow
        self.assertEqual(self.submit()["data"]["execution_status"], "CANCELLED")
        self.upstream.modify_price.assert_not_called()

    def test_submit_wins(self):
        def post(*args, **kwargs):
            self.assertEqual(self.cancel()[0]["operation_result"], "REFUSED")
            return {"status": "ACCEPTED", "submissionId": "s1"}

        self.workflow.enqueue(self.task)
        self.upstream.modify_price.side_effect = post
        self.run_step()
        self.assertEqual(self.cancel()[0]["operation_result"], "REFUSED")
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.assertEqual(self.cancel()[0]["operation_result"], "REFUSED")
        self.upstream.modify_price.assert_called_once()

    def test_unknown_not_cancellable(self):
        self.workflow.enqueue(self.task)
        self.upstream.modify_price.side_effect = UpstreamError("timeout")
        self.run_step()
        self.assertEqual(self.cancel()[0]["operation_result"], "REFUSED")
        self.assertEqual(self.run_step(61).outcome["status"], "UNKNOWN")
        self.assertEqual(self.cancel()[0]["operation_result"], "REFUSED")

    def test_batch_permissions_audit_and_restart(self):
        rid = self.task.request_id
        self.workflow.enqueue(self.task)
        for access in ({"can_write": False}, {"allowed_shops": frozenset()}, {"client_id": "other"}):
            rows = self.admin(**access).cancel([rid, "missing"], "ops", "withdraw")
            self.assertEqual(rows[0]["operation_result"], "REFUSED")
            self.assertEqual({**rows[0], "request_id": "missing"}, rows[1])
        rows = self.cancel("missing", rid, rid)
        self.assertEqual([x["operation_result"] for x in rows], ["REFUSED", "CANCELLED", "ALREADY_CANCELLED"])
        self.restart()
        self.assertFalse(self.workflow.enqueue(self.task).newly_enqueued)
        self.assertEqual(self.submit()["code"], "CANCELLED_BEFORE_SUBMISSION")
        self.assertEqual(self.admin().tasks("cancelled")[0]["request_id"], rid)
        history = self.admin().history(rid)
        self.assertEqual(sum(row["kind"] == "OUTCOME" for row in history), 1)
        event = next(row for row in history if row["kind"] == "CANCEL" and row["status"] == "CANCELLED")
        audit = json.loads(event["detail"])
        self.assertEqual(audit["operator_id"], "ops")
        self.assertEqual(audit["reason"], "withdraw")
        self.assertEqual(audit["previous_status"], "WAITING")
        self.assertEqual(audit["request_id"], rid)
        self.assertEqual(self.workflow.get(rid).task.operator_id, self.task.operator_id)
        with tx(self.pool) as db:
            self.assertEqual(review_inventory(db), [])
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()

    def test_cancel_under_both_pauses_and_resend(self):
        from pricing.control_store import ControlStore

        self.workflow.enqueue(self.task)
        ControlStore(self.pool).set_paused(True, "ops")
        with tx(self.pool) as db:
            db.execute("UPDATE pricing_tasks SET paused_at=1")
        self.cancel()
        body = self.workflow.get(self.task.request_id).outcome
        self.assertEqual(body["status"], "CANCELLED")
        self.assertEqual(body["cancel_reason"], "withdraw")
        self.assertEqual(body["cancelled_by"], "ops")
        self.assertEqual(body["cancelled_at"], "1970-01-01T00:01:40+00:00")
        self.assertIsNone(body["old_price"])
        self.receiver.post.return_value = response(400)
        self.assertEqual(self.run_step().delivery_status, "FAILED")
        self.restart()
        self.admin().resend(self.task.request_id, "operator2")
        self.receiver.post.return_value = response(204)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual([call.kwargs["json"] for call in self.receiver.post.call_args_list],
                         [{**body, "status": "FAILED"}] * 2)
        self.upstream.modify_price.assert_not_called()

    def test_retry_release_only_owner(self):
        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.run_step()
        self.workflow.enqueue(replace(self.task, request_id="waiter"))
        self.assertEqual(self.cancel("waiter")[0]["operation_result"], "CANCELLED")
        self.upstream.get_item.side_effect = None
        other = replace(self.task, request_id="other", approval_id="new")
        self.assertEqual(self.pricing.update_price(self.access, **asdict(other), dry_run=False)["code"], "LISTING_BUSY")
        self.assertEqual(self.cancel()[0]["operation_result"], "CANCELLED")
        self.assertEqual(self.pricing.update_price(self.access, **asdict(other), dry_run=False)["code"],
                         "PRICE_UPDATE_SUBMITTED")

    def test_missing_evidence(self):
        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        self.run_step()
        with tx(self.pool) as db:
            db.execute("UPDATE approval_executions SET stage='UNKNOWN'")
        self.assertEqual(self.cancel()[0]["operation_result"], "REFUSED")
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)

    def test_rollback_one_item(self):
        self.workflow.enqueue(self.task)
        self.workflow.enqueue(replace(self.task, request_id="other"))
        self.direct("""CREATE TRIGGER reject_outcome BEFORE INSERT ON workflow_events FOR EACH ROW
            BEGIN
                IF NEW.kind='OUTCOME' AND NEW.request_id='test-request' THEN
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test';
                END IF;
            END""")
        self.addCleanup(self.direct, "DROP TRIGGER IF EXISTS reject_outcome")
        rows = self.cancel(self.task.request_id, "other")
        self.assertEqual([r["operation_result"] for r in rows], ["STORAGE_ERROR", "CANCELLED"])
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
        self.assertIsNone(self.pricing.store.get(self.access.client_id, self.task.request_id))
        self.assertEqual(self.admin().history(self.task.request_id)[-1]["status"], "STORAGE_ERROR")

    def test_outcome_alone_blocks_claim(self):
        # A retained workflow result must suffice even without an execution row.
        self.workflow.enqueue(self.task)
        outcome = {"request_id": self.task.request_id, "status": "CANCELLED",
                   "code": "CANCELLED_BEFORE_SUBMISSION", "message": "cancelled"}
        with tx(self.pool) as db:
            db.execute("UPDATE pricing_tasks SET outcome=%s, delivery_status='DISABLED', next_attempt_at=NULL",
                       (json.dumps(outcome),))
        self.assertEqual(self.submit()["data"]["execution_status"], "CANCELLED")
        self.assertFalse(self.workflow.enqueue(self.task).newly_enqueued)
        self.assertFalse(self.workflow.run_once())
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()

    def test_cli_partial_batch(self):
        self.workflow.enqueue(self.task)
        self.workflow.enqueue(replace(self.task, request_id="second"))
        rc, rows = self.cli("missing", self.task.request_id, "second", "second")
        self.assertEqual(rc, 1)
        self.assertEqual([r["operation_result"] for r in rows],
                         ["REFUSED", "CANCELLED", "CANCELLED", "ALREADY_CANCELLED"])
        self.assertEqual(len(self.admin().tasks("cancelled")), 2)
        self.assertFalse(self.workflow.run_once())
