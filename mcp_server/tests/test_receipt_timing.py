import sqlite3
from contextlib import closing
from dataclasses import asdict
from unittest.mock import patch

from integrations.sp_http import SubmissionResponse, UpstreamError
from test_workflow import WorkflowCase, quote


class ReceiptTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.now = 0
        self.workflow.enqueue(self.task)

    def simulate(self, at, timeout=False):
        def post(*args):
            self.now = at
            if timeout:
                raise UpstreamError("timeout")
            return {"status": "ACCEPTED", "submissionId": "id"}

        save = self.pricing.store.put_result

        def delayed(*args, **kwargs):
            if args[2] == "SUBMITTING":
                self.now += 3
            return save(*args, **kwargs)

        self.upstream.modify_price.side_effect = post
        with patch.object(self.pricing.store, "put_result", delayed):
            state = self.run_step()
        self.assertEqual(self.now, at + 3)
        self.assertEqual(state.verification_deadline, at + 60)
        self.assertEqual(state.submission_t0, at)
        self.assertIsNone(state.outcome)
        self.receiver.post.assert_not_called()
        self.upstream.modify_price.assert_called_once()

    def test_receipt_clock_and_crash(self):
        self.simulate(2)
        self.restart()
        self.assertEqual(self.workflow.get(self.task.request_id).submission_t0, 2)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step().outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_timeout_clock_and_final_unknown(self):
        self.simulate(8, timeout=True)
        self.restart()
        result = self.run_step(57)
        self.assertEqual(result.outcome["status"], "UNKNOWN")
        self.assertEqual(result.verification_attempts, 0)
        self.assertEqual(self.run_step().delivery_status, "DELIVERED")
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()

    def test_retry_uses_original_time_and_atomic_write(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TRIGGER reject_t0 BEFORE UPDATE OF submission_t0 ON pricing_tasks
                         BEGIN SELECT RAISE(ABORT, 'no write'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        record = self.pricing.store.get(self.access.client_id, self.task.request_id)
        self.assertEqual(record.status, "SUBMITTING")
        self.assertIsNone(record.submission_t0)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DROP TRIGGER reject_t0")
        self.now = 10
        self.pricing.flush_receipt(self.access.client_id, self.task.request_id)
        self.assertEqual(self.workflow.get(self.task.request_id).submission_t0, 0)
        self.assertEqual(self.run_step().verification_deadline, 60)
        self.upstream.modify_price.assert_called_once()

    def test_crash_before_schedule_preserves_t0(self):
        self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.restart()
        self.now = 61
        self.assertEqual(self.run_step().outcome["status"], "UNKNOWN")
        self.upstream.get_item.assert_called_once()
        self.upstream.modify_price.assert_called_once()

    def test_transport_event_precedes_decoder_and_cleanup(self):
        self.now = 12
        self.upstream.modify_price.return_value = SubmissionResponse(
            {"status": "ACCEPTED", "submissionId": "id"}, 4)
        self.assertEqual(self.run_step().verification_deadline, 64)

    def test_transport_timeout_precedes_cleanup(self):
        self.now = 14
        self.upstream.modify_price.side_effect = UpstreamError("timeout", detected_at=8)
        self.assertEqual(self.run_step().verification_deadline, 68)

    def test_late_enqueue_reuses_original_mcp_time(self):
        task = {**asdict(self.task), "request_id": "later", "seller_sku": "other"}
        self.pricing.update_price(self.access, **task, dry_run=False)
        self.now = 20
        self.assertEqual(self.workflow.enqueue(type(self.task)(**task)).submission_t0, 0)
