"""Offline acceptance of durable manual MQ submission control."""

import json
import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict, replace
from threading import Event

from pricing.control_store import ControlStore
from pricing.operations import TaskAdmin
from test_workflow import WorkflowCase, quote


class PauseTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.controls = ControlStore(self.path)
        self.task = replace(self.task, expected_current_price="49.99")

    def cli(self, action):
        env = {**os.environ, "MCP_ENABLED": "false", "WORKFLOW_ENABLED": "true",
               "MCP_DB_PATH": str(self.path), "MCP_CLIENT_ID": self.access.client_id,
               "SP_BASE_URL": "http://example.invalid", "SP_API_KEY": "test-key",
               "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true",
               "MCP_ALLOWED_SHOPS": "H4-A1", "MCP_ALLOWED_MARKETPLACES": "FR",
               "RESULT_CALLBACK_ENABLED": "false", "KAFKA_ENABLED": "false"}
        result = subprocess.run(
            [sys.executable, "-B", "-m", "mcp_server.admin", action, "--operator", "ops"],
            env=env, capture_output=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_pause_epoch(self):
        entered, release = Event(), Event()

        def blocked(*args):
            entered.set()
            self.assertTrue(release.wait(25))
            return quote("49.99")

        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = blocked
        with ThreadPoolExecutor(1) as pool:
            step = pool.submit(self.workflow.run_once)
            try:
                self.assertTrue(entered.wait(5))
                self.assertTrue(self.cli("pause")["manual_paused"])
                self.assertFalse(self.cli("resume")["manual_paused"])
            finally:
                release.set()
            self.assertTrue(step.result())
        self.upstream.modify_price.assert_not_called()
        self.assertEqual(self.workflow.get(self.task.request_id).submission_attempts, 0)
        self.upstream.get_item.side_effect = None
        self.run_step()
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.upstream.modify_price.assert_called_once()

    def test_restart_and_changed_price(self):
        self.controls.set_paused(True, "ops")
        self.workflow.enqueue(self.task)
        self.now += 3601
        self.restart()
        self.assertEqual(ControlStore(self.path).current(), (True, 1))
        self.assertFalse(self.workflow.run_once())
        self.upstream.get_item.assert_not_called()
        self.controls.set_paused(False, "ops")
        self.upstream.get_item.return_value = quote("48.99")
        self.assertEqual(self.run_step().outcome["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.upstream.modify_price.assert_not_called()

    def test_pause_during_post_allows_verification_and_delivery(self):
        def accepted(*args, **kwargs):
            self.controls.set_paused(True, "ops")
            return {"status": "ACCEPTED", "submissionId": "s1"}

        self.upstream.modify_price.side_effect = accepted
        self.workflow.enqueue(self.task)
        self.run_step()
        self.workflow.enqueue(replace(self.task, request_id="other"))
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.run_step()
        self.receiver.post.assert_called_once()
        self.assertFalse(self.workflow.run_once())
        self.upstream.modify_price.assert_called_once()

    def test_independent_mcp(self):
        self.controls.set_paused(True, "ops")
        self.workflow.enqueue(replace(self.task, request_id="other", seller_sku="OTHER"))
        result = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(result["code"], "PRICE_UPDATE_SUBMITTED")
        self.assertFalse(self.workflow.run_once())

    def test_independent_system_pause(self):
        admin = TaskAdmin(self.pricing, self.access)
        self.workflow.enqueue(self.task)
        for manual_first in (True, False):
            with closing(sqlite3.connect(self.path)) as db, db:
                db.execute("UPDATE pricing_tasks SET paused_at=?", (self.now,))
            self.controls.set_paused(True, "ops")
            self.assertTrue(admin.health()["manual_paused"])
            self.assertTrue(admin.health()["system_paused"])
            if manual_first:
                self.controls.set_paused(False, "ops")
                self.assertTrue(admin.health()["system_paused"])
            else:
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("UPDATE pricing_tasks SET paused_at=NULL")
                self.assertTrue(admin.health()["manual_paused"])
            self.assertFalse(self.workflow.run_once())
        self.controls.set_paused(False, "ops")
        self.run_step()
        self.upstream.modify_price.assert_called_once()

    def test_control_audit(self):
        with self.assertRaises(ValueError):
            self.controls.set_paused(True, " ")
        self.assertEqual(self.controls.current(), (False, 0))
        self.assertEqual(self.controls.set_paused(True, "one"), 1)
        self.assertEqual(self.controls.set_paused(True, "two"), 1)
        self.assertEqual(self.controls.set_paused(False, "three"), 2)
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute("SELECT actor, epoch, event_at FROM workflow_controls ORDER BY id").fetchall()
        self.assertEqual([(actor, epoch) for actor, epoch, _ in rows], [("one", 1), ("two", 1), ("three", 2)])
        self.assertTrue(all(at > 0 for _, _, at in rows))

    def test_receipt_before_schedule_survives_paused_restart(self):
        self.workflow.enqueue(self.task)
        self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.controls.set_paused(True, "ops")
        self.restart()
        self.assertIsNotNone(self.run_step().verification_deadline)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_pause_between_claim_and_precheck(self):
        self.workflow.enqueue(self.task)
        lease = self.workflow.store.claim_due(self.access.client_id, self.now, "PRECHECK")
        self.controls.set_paused(True, "ops")
        self.workflow._submit(lease)
        self.upstream.get_item.assert_not_called()
        self.assertFalse(self.workflow.run_once())
        self.controls.set_paused(False, "ops")
        self.run_step()
        self.upstream.modify_price.assert_called_once()

    def test_system_pause_during_precheck(self):
        def pause(*args):
            with closing(sqlite3.connect(self.path)) as db, db:
                db.execute("UPDATE pricing_tasks SET paused_at=?", (self.now,))
            return quote("49.99")

        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = pause
        self.run_step()
        self.upstream.modify_price.assert_not_called()
        self.assertFalse(self.workflow.run_once())
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE pricing_tasks SET paused_at=NULL")
        self.upstream.get_item.side_effect = None
        self.run_step()
        self.upstream.modify_price.assert_called_once()
