import io
import json
import os
import pymysql
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import anyio

from integrations.result_http import ResultHttpClient
from mcp_server.admin import main
from pricing.operations import TaskAdmin
from pricing.db.errors import DatabaseUnavailable
from pricing.db.tx import tx
from test_workflow import WorkflowCase, quote, response


class OperationsTests(WorkflowCase):
    def admin(self, **overrides):
        access = replace(self.access, **overrides)
        return TaskAdmin(self.pricing, access, can_resend=True, clock=lambda: self.now)

    def test_bad_row_cannot_starve_other_tasks_or_terminate_worker(self):
        self.workflow.enqueue(self.task)
        self.workflow.enqueue(replace(self.task, request_id="z"))
        with tx(self.pool) as db:
            db.execute("UPDATE pricing_tasks SET task='broken' WHERE request_id=%s", (self.task.request_id,))
        self.upstream.get_item.return_value = quote("42.99")

        async def exercise():
            with anyio.fail_after(4):
                async with anyio.create_task_group() as group:
                    group.start_soon(self.workflow.run)
                    while self.workflow.get("z").delivery_status != "DELIVERED":
                        await anyio.sleep(0.02)
                    self.assertTrue(self.admin().health()["healthy"])
                    group.cancel_scope.cancel()

        anyio.run(exercise)
        self.restart()
        self.assertFalse(self.workflow.run_once())
        self.assertEqual(self.admin().tasks("isolated")[0]["request_id"], self.task.request_id)
        self.receiver.post.assert_called_once()

    def test_temporary_task_errors_back_off_and_stop_after_restart(self):
        self.workflow.enqueue(self.task)
        with patch.object(self.workflow, "_submit", side_effect=pymysql.err.OperationalError("private message")):
            self.assertTrue(self.workflow.run_once())
            self.assertFalse(self.workflow.run_once())
        self.restart()
        with patch.object(self.workflow, "_submit", side_effect=pymysql.err.OperationalError("private message")):
            for delay in (2, 5, 10):
                self.now += delay
                self.assertTrue(self.workflow.run_once())
        # 重试预算用完即停；此后只由恢复周期重新拉起，见 test_storage_faults.RecoveryTests。
        self.assertFalse(self.workflow.run_once())
        history = self.admin().history(self.task.request_id)
        self.assertEqual(history[-1]["status"], "ISOLATED")
        self.assertNotIn("private message", str(history))
        self.upstream.modify_price.assert_not_called()

    def test_p2_runtime_exception_never_posts_again(self):
        self.workflow.enqueue(self.task)
        self.upstream.modify_price.side_effect = RuntimeError("secret")
        self.workflow.run_once()
        self.restart()
        self.upstream.get_item.return_value = quote("42.99")
        for delay in (2, 2, 5, 10):
            self.now += delay
            self.workflow.run_once()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_optional_business_acknowledgement(self):
        client = ResultHttpClient("http://receiver.invalid", session=self.receiver, success_code=0,
                                  retry_codes=frozenset({50001}))
        for body, success, retry in (
            (b'{"code":0}', True, False), (b'{"code":50001}', False, True),
            (b'{"code":false}', False, False), (b'{"code":7}', False, False), (b'', False, False),
        ):
            reply = response(200)
            reply._content = body
            self.receiver.post.return_value = reply
            attempt = client.send({})
            self.assertEqual((attempt.delivered, attempt.retryable), (success, retry))

    def test_resend_uses_original_payload_even_after_restart(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        original = self.run_step(2).outcome
        self.receiver.post.return_value = response(401)
        self.run_step()
        admin = self.admin()
        failed = admin.tasks("failed")[0]
        self.assertEqual(failed["last_error"], "HTTP_401")
        self.assertEqual(failed["last_delivery_at"], self.now)
        admin.resend(self.task.request_id, "operator-2")
        with self.assertRaises(ValueError):
            admin.resend(self.task.request_id, "operator-3")
        self.restart()
        self.receiver.post.return_value = response(503)
        self.assertEqual(self.run_step().delivery_status, "FAILED")
        self.assertFalse(self.workflow.run_once())
        admin.resend(self.task.request_id, "operator-3")
        self.receiver.post.return_value = response(204)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertEqual(admin.tasks("failed"), [])
        attempts = [e for e in admin.history(self.task.request_id) if e["kind"] == "RESEND"]
        self.assertEqual([e["status"] for e in attempts], ["FAILED", "DELIVERED"])
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()
        self.assertEqual([c.kwargs["json"] for c in self.receiver.post.call_args_list],
                         [{**original, "status": "SUCCESS"}] * 3)

    def test_unknown_review_requires_evidence_and_keeps_original_outcome(self):
        self.workflow.enqueue(self.task)
        self.assertEqual(self.admin().tasks("unfinished", older_than=5), [])
        with self.legacy_unresolved():
            for delay in (0, 2, 5, 10, 43):
                state = self.run_step(delay)
        original = state.outcome
        self.assertEqual(original["status"], "UNKNOWN")
        self.run_step()
        self.now += 86400
        admin = self.admin()
        rid = self.task.request_id
        self.assertEqual(admin.tasks("unknown", older_than=3600)[0]["request_id"], rid)
        with self.assertRaises(ValueError):
            admin.review(rid, "alice", "CONFIRMED", "ticket-123")
        self.assertEqual(admin.recheck(rid, "alice")["status"], "SUBMITTED")
        self.assertEqual(len(admin.tasks("unknown")), 1)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(admin.recheck(rid, "alice")["status"], "CONFIRMED")
        admin.review(rid, "alice", "CONFIRMED", "ticket-123")
        self.assertEqual(admin.tasks("unknown"), [])
        self.assertEqual(self.workflow.get(rid).outcome, original)
        self.assertEqual(admin.history(rid)[-1]["actor"], "alice")
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()

    def test_management_rejects_cross_client_or_unauthorized_access(self):
        self.workflow.enqueue(self.task)
        self.assertEqual(self.admin(client_id="other").tasks("unfinished"), [])
        with self.assertRaises(PermissionError):
            self.admin(can_read=False).tasks("unfinished")
        with self.assertRaises(PermissionError):
            self.admin(allowed_shops=frozenset()).recheck(self.task.request_id, "alice")
        self.upstream.get_item.assert_not_called()

    def test_worker_recovers_after_database_read_only_without_restart(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        delays = []
        acquire = self.pool.acquire

        def temporary_outage(*args, **kwargs):
            # 原用例用只读库模拟存储故障；MySQL 下改为连接池暂时拿不到连接，持续到第 2 次休眠之后。
            if len(delays) < 2:
                raise DatabaseUnavailable("simulated outage")
            return acquire(*args, **kwargs)

        async def exercise():
            async def advance(delay):
                delays.append(delay)
                self.now += delay
                if delay == 0.25 or len(delays) > 5:
                    group.cancel_scope.cancel()
                await anyio.lowlevel.checkpoint()

            async with anyio.create_task_group() as group:
                with patch("pricing.workflow.sleep", advance):
                    await self.workflow.run()

        with patch.object(self.pool, "acquire", temporary_outage):
            anyio.run(exercise)
        # Initial failure, one failed probe, then two consecutive successful probes.
        self.assertEqual(delays[:3], [30, 30, 30])
        self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_called_once()

    def test_unrecoverable_store_failure_stops_worker_without_killing_lifespan(self):
        wait = AsyncMock()
        with patch.object(self.workflow.store, "due_row", side_effect=pymysql.err.DatabaseError("corrupt")), \
                patch("pricing.workflow.sleep", wait), self.assertLogs("pricing.workflow", level="CRITICAL"):
            anyio.run(self.workflow.run)
        wait.assert_not_awaited()
        health = self.admin().health()
        self.assertFalse(health["healthy"])
        self.assertEqual(health["status"], "STOPPED")
        self.assertEqual(health["consecutive_errors"], 1)

    def test_manual_resend_write_failure_recovers_without_resending_again(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        original = self.run_step(2).outcome
        self.receiver.post.return_value = response(401)
        self.run_step()
        self.admin().resend(self.task.request_id, "operator-2")
        self.receiver.post.return_value = response(204)
        with patch.object(self.workflow.store, "save", side_effect=pymysql.err.OperationalError()):
            for delay in (0, 2, 5, 10):
                self.run_step(delay)
        self.assertEqual(self.run_step(60).delivery_status, "DELIVERED")
        self.assertEqual([c.kwargs["json"] for c in self.receiver.post.call_args_list],
                         [{**original, "status": "SUCCESS"}] * 2)
        self.assertEqual(self.admin().tasks("isolated"), [])
        self.upstream.modify_price.assert_called_once()

    def test_missing_resend_payload_is_isolated_and_never_treated_as_new_task(self):
        self.workflow.enqueue(self.task)
        with tx(self.pool) as db:
            db.execute("UPDATE pricing_tasks SET delivery_status='RESEND_PENDING'")
        self.assertTrue(self.workflow.run_once())
        self.assertFalse(self.workflow.run_once())
        self.assertEqual(len(self.admin().tasks("isolated")), 1)
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()
        self.receiver.post.assert_not_called()

    def test_cli_inspects_and_queues_without_recovery_or_post(self):
        self.workflow.enqueue(self.task)
        self.upstream.get_item.return_value = quote("42.99")
        self.receiver.post.return_value = response(400)
        self.run_step()
        self.run_step()
        env = {
            "MCP_ENABLED": "false", "WORKFLOW_ENABLED": "true", **self.db_env(),
            "SP_BASE_URL": "http://example.invalid", "SP_API_KEY": "test-key", "MCP_CLIENT_ID": self.access.client_id,
            "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true", "MCP_ALLOWED_SHOPS": "H4-A1",
            "MCP_ALLOWED_MARKETPLACES": "FR", "RESULT_CALLBACK_ENABLED": "true",
            "RESULT_CALLBACK_URL": "http://example.invalid/results",
        }
        with patch.dict(os.environ, env, clear=True), patch("requests.Session.post") as send, \
                patch("pricing.store.ExecutionStore.recover_on_start") as recover:
            for args in (["list", "failed"], ["resend", self.task.request_id, "--operator", "ops"]):
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(main(args), 0)
                self.assertIn(self.task.request_id, output.getvalue())
            self.assertEqual(json.loads(output.getvalue())["delivery_status"], "RESEND_PENDING")
            recover.assert_not_called()
            send.assert_not_called()
        # The CLI scheduled against wall time. Advance this fixture's fake worker clock to that instant.
        self.now = self.workflow.get(self.task.request_id).next_attempt_at
        self.receiver.post.return_value = response(204)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_not_called()

    def test_unresolved_age_does_not_unlock_and_rejection_must_match_submission(self):
        self.workflow.enqueue(self.task)
        with self.legacy_unresolved():
            for delay in (0, 2, 5, 10, 43, 0):
                self.run_step(delay)
        self.now += 999999
        admin = self.admin()
        rid = self.task.request_id
        admin.review(rid, "alice", "UNKNOWN", "ticket-123")
        issue = {"severity": "ERROR", "submissionId": "old", "attributeNames": ["our_price"]}
        self.upstream.get_item.return_value = quote(issues=[issue])
        self.assertEqual(admin.recheck(rid, "alice")["status"], "SUBMITTED")
        with tx(self.pool) as db:
            self.assertEqual(db.execute("SELECT occupied FROM executions").fetchone()[0], 1)
        self.upstream.get_item.return_value = quote(issues=[dict(issue, submissionId="s1")])
        self.assertEqual(admin.recheck(rid, "alice")["status"], "REJECTED")
        admin.review(rid, "alice", "REJECTED", "ticket-123")
        resolved = admin.tasks("resolved")[0]
        self.assertEqual((resolved["original_status"], resolved["execution_status"]), ("UNKNOWN", "REJECTED"))
        with tx(self.pool) as db:
            self.assertEqual(db.execute("SELECT occupied FROM executions").fetchone()[0], 0)
        self.assertFalse(self.workflow.run_once())
        self.upstream.modify_price.assert_called_once()

    def test_health_is_stale_when_worker_stalls(self):
        self.assertFalse(self.admin().health()["healthy"])
        self.workflow._poll()
        self.assertTrue(self.admin().health()["healthy"])
        self.now += 61
        self.assertFalse(self.admin().health()["healthy"])

    def test_simultaneous_resend_requests_queue_only_once(self):
        self.workflow.enqueue(self.task)
        self.upstream.get_item.return_value = quote("42.99")
        self.receiver.post.return_value = response(400)
        self.run_step()
        self.run_step()
        admin = self.admin()

        def request(actor):
            try:
                admin.resend(self.task.request_id, actor)
            except ValueError:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sum(pool.map(request, ["ops-1", "ops-2"])), 1)
        self.receiver.post.return_value = response(204)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.assertFalse(self.workflow.run_once())
        self.assertEqual(self.receiver.post.call_count, 2)
        self.upstream.modify_price.assert_not_called()

    def test_unexpected_precheck_error_does_not_block_another_task(self):
        self.workflow.enqueue(self.task)
        self.workflow.enqueue(replace(self.task, request_id="z", seller_sku="unrelated"))
        self.upstream.get_item.side_effect = [RuntimeError("private message"), quote("42.99")]
        with self.assertLogs("pricing.workflow") as logs:
            self.workflow.run_once()
        self.assertNotIn("private message", str(logs.output))
        self.assertTrue(self.workflow.run_once())
        self.assertEqual(self.workflow.get("z").outcome["status"], "NO_CHANGE")
        self.assertEqual(self.admin().tasks("isolated")[0]["fault"], "RuntimeError")
        self.upstream.modify_price.assert_not_called()
