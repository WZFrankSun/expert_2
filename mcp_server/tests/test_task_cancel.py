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
from test_workflow import WorkflowCase, quote, response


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
