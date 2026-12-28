"""Same-listing queueing and the controlled manual release of an unresolved listing (#22)."""
import io
import json
import os
from contextlib import redirect_stdout
from dataclasses import asdict, replace
from unittest.mock import patch

from mcp_server.admin import main
from pricing.contract import format_money
from pricing.operations import TaskAdmin
from pricing.store import ExecutionStore
from test_workflow import WorkflowCase, quote


class ListingCase(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.price = "49.99"
        self.applies = True
        self.upstream.get_item.side_effect = lambda *args, **kwargs: quote(self.price)

        def post(target, price):
            if self.applies:
                self.price = format_money(price)
            return {"status": "ACCEPTED", "submissionId": f"s{self.upstream.modify_price.call_count}"}

        self.upstream.modify_price.side_effect = post
        self.first = replace(self.task, request_id="req-a")
        self.second = replace(self.task, request_id="req-b", approval_id="approval-2", new_price="41.99")

    def drive(self, seconds):
        for _ in range(seconds):
            self.now += 1
            while self.workflow.run_once():
                pass

    def outcome(self, request_id):
        outcome = self.workflow.get(request_id).outcome
        return outcome and (outcome["status"], outcome["code"])

    def admin(self):
        return TaskAdmin(self.pricing, self.access, can_resend=True, clock=lambda: self.now)


class ListingQueueTests(ListingCase):
    def test_waiter_spends_no_retries_and_submits_after_owner_confirms(self):
        self.workflow.enqueue(self.first)
        self.workflow.enqueue(self.second)
        self.drive(120)
        self.assertEqual(self.outcome("req-a")[0], "CONFIRMED")
        self.assertEqual(self.outcome("req-b")[0], "CONFIRMED")
        self.assertEqual(self.workflow.get("req-b").submission_attempts, 0)
        self.assertEqual(self.upstream.modify_price.call_count, 2)

    def test_waiter_submits_after_owner_times_out(self):
        self.applies = False
        self.workflow.enqueue(self.first)
        self.workflow.enqueue(self.second)
        self.drive(55)
        self.assertIsNone(self.workflow.get("req-b").outcome)
        self.assertEqual(self.upstream.modify_price.call_count, 1)
        self.applies = True
        self.drive(15)
        self.assertEqual(self.outcome("req-a"), ("UNKNOWN", "PRICE_VERIFICATION_TIMEOUT"))
        self.assertEqual(self.outcome("req-b")[0], "CONFIRMED")
        self.assertEqual(self.upstream.modify_price.call_count, 2)

    def test_timeout_releases_listing_and_keeps_approval_consumed(self):
        self.applies = False
        self.workflow.enqueue(self.first)
        self.drive(62)
        self.assertEqual(self.outcome("req-a"), ("UNKNOWN", "PRICE_VERIFICATION_TIMEOUT"))
        self.assertEqual([(e["status"], e["detail"]) for e in self.admin().history("req-a") if e["kind"] == "RELEASE"],
                         [("RELEASED", "AUTO")])
        self.applies = True
        self.workflow.enqueue(self.second)
        self.drive(5)
        self.assertEqual(self.outcome("req-b")[0], "CONFIRMED")
        self.workflow.enqueue(replace(self.first, request_id="req-c"))
        self.drive(2)
        self.assertEqual(self.outcome("req-c"), ("REJECTED", "APPROVAL_CONSUMED"))
        self.assertEqual(self.upstream.modify_price.call_count, 2)

    def test_recheck_after_automatic_release_shows_the_latest_price(self):
        self.applies = False
        self.workflow.enqueue(self.first)
        self.drive(62)
        self.price = "42.99"
        checked = self.admin().recheck("req-a", "ops")
        self.assertEqual((checked["status"], checked["code"], checked["current_price"]),
                         ("SUBMITTED", "PRICE_UPDATE_SUBMITTED", "42.99"))
        self.assertEqual(self.outcome("req-a"), ("UNKNOWN", "PRICE_VERIFICATION_TIMEOUT"))
        self.assertEqual(self.pricing.store.get(self.access.client_id, "req-a").status, "SUBMITTED")

    def test_timeout_reports_the_real_result_when_already_confirmed(self):
        self.applies = False
        self.workflow.enqueue(self.first)
        self.drive(55)
        release = ExecutionStore.release_unresolved

        def confirmed_first(db, client_id, request_id, *args, **kwargs):
            db.execute("UPDATE executions SET status='CONFIRMED', occupied=0, "
                       "result=JSON_SET(result, '$.data.execution_status', 'CONFIRMED') WHERE request_id=%s", (request_id,))
            return release(db, client_id, request_id, *args, **kwargs)

        with patch.object(ExecutionStore, "release_unresolved", confirmed_first):
            self.drive(8)
        self.assertEqual(self.outcome("req-a")[0], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_waiter_fails_locked_behind_a_legacy_unresolved_owner(self):
        self.applies = False
        self.workflow.enqueue(self.first)
        with self.legacy_unresolved():
            self.drive(62)
        self.workflow.enqueue(self.second)
        self.drive(5)
        self.assertEqual(self.outcome("req-a"), ("UNKNOWN", "PRICE_VERIFICATION_TIMEOUT"))
        self.assertEqual(self.outcome("req-b"), ("FAILED", "LISTING_LOCKED"))
        self.assertEqual(self.workflow.get("req-b").submission_attempts, 0)
        # The reported failure is final. Replaying the same request never submits.
        replay = self.pricing.update_price(self.access, **asdict(self.second), dry_run=False)
        self.assertEqual(replay["code"], "LISTING_LOCKED")
        self.assertEqual(self.upstream.modify_price.call_count, 1)

    def test_waiter_fails_locked_behind_an_unreadable_owner(self):
        """占用者的任务内容或执行记录损坏后不会再推进，排队任务要有结论，不能一直等。"""
        for damage in ("UPDATE pricing_tasks SET task='{}' WHERE request_id='req-a'",
                       "UPDATE executions SET result='{}' WHERE request_id='req-a'"):
            with self.subTest(damage=damage):
                self.reset_data()
                self.restart()
                self.price = "49.99"
                self.workflow.enqueue(self.first)
                self.workflow.run_once()
                self.workflow.enqueue(self.second)
                self.direct(damage)
                self.drive(5)
                self.assertEqual(self.outcome("req-b"), ("FAILED", "LISTING_LOCKED"))

    def test_mcp_owner_blocks_only_within_its_verification_window(self):
        self.applies = False
        direct = self.pricing.update_price(self.access, **asdict(self.first), dry_run=False)
        self.assertEqual(direct["data"]["execution_status"], "SUBMITTED")
        self.workflow.enqueue(self.second)
        self.drive(50)
        self.assertIsNone(self.workflow.get("req-b").outcome)
        self.assertEqual(self.workflow.get("req-b").submission_attempts, 0)
        self.drive(30)
        self.assertEqual(self.outcome("req-b"), ("FAILED", "LISTING_LOCKED"))
        self.assertEqual(self.upstream.modify_price.call_count, 1)


class ListingReleaseTests(ListingCase):
    def setUp(self):
        super().setUp()
        self.applies = False
        self.workflow.enqueue(self.first)
        with self.legacy_unresolved():
            self.drive(90)
        self.assertEqual(self.outcome("req-a"), ("UNKNOWN", "PRICE_VERIFICATION_TIMEOUT"))
        self.applies = True

    def test_release_requires_evidence_and_unknown_outcome(self):
        with self.assertRaises(ValueError):
            self.admin().release("req-a", "ops", " ")
        with self.assertRaises(ValueError):
            self.admin().release("missing", "ops", "TICKET-1")
        self.workflow.enqueue(self.second)
        self.drive(5)
        self.assertEqual(self.outcome("req-b"), ("FAILED", "LISTING_LOCKED"))
        with self.assertRaises(ValueError):
            self.admin().release("req-b", "ops", "TICKET-1")

    def test_release_unlocks_listing_but_never_the_approval(self):
        self.admin().release("req-a", "ops", "TICKET-1")
        with self.assertRaises(ValueError):
            self.admin().release("req-a", "ops", "TICKET-1")
        third = replace(self.task, request_id="req-c", approval_id="approval-3", new_price="40.99")
        self.workflow.enqueue(third)
        self.drive(30)
        self.assertEqual(self.outcome("req-c")[0], "CONFIRMED")
        self.assertEqual(self.upstream.modify_price.call_count, 2)
        reused = replace(self.task, request_id="req-d", new_price="39.99")
        result = self.pricing.update_price(self.access, **asdict(reused), dry_run=False)
        self.assertEqual(result["code"], "APPROVAL_CONSUMED")
        self.assertEqual(self.upstream.modify_price.call_count, 2)
        events = [e for e in self.admin().history("req-a") if e["kind"] == "RELEASE"]
        self.assertEqual([(e["status"], e["detail"], e["actor"]) for e in events], [("RELEASED", "TICKET-1", "ops")])
        self.assertEqual([t["request_id"] for t in self.admin().tasks("unknown")], [])
        self.assertIn("req-a", [t["request_id"] for t in self.admin().tasks("resolved")])

    def test_cli_release(self):
        env = {
            "MCP_ENABLED": "false", "WORKFLOW_ENABLED": "true", **self.db_env(),
            "SP_BASE_URL": "http://example.invalid", "SP_API_KEY": "test-key", "MCP_CLIENT_ID": self.access.client_id,
            "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true", "MCP_ALLOWED_SHOPS": "H4-A1",
            "MCP_ALLOWED_MARKETPLACES": "FR",
        }
        with patch.dict(os.environ, env, clear=True), patch("pricing.store.ExecutionStore.recover_on_start") as recover:
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(main(["release", "req-a", "--operator", "ops", "--evidence", "TICKET-9"]), 0)
            recover.assert_not_called()
        self.assertEqual(json.loads(output.getvalue()), {"request_id": "req-a", "listing": "RELEASED"})
        with patch.dict(os.environ, env, clear=True), redirect_stdout(io.StringIO()):
            self.assertEqual(main(["release", "req-a", "--operator", "ops", "--evidence", "TICKET-9"]), 2)
