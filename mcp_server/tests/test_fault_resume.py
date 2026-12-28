from dataclasses import asdict, replace

from integrations.sp_http import UpstreamError
from pricing.control_store import ControlStore
from pricing.dispatch import Dispatcher
from test_workflow import WorkflowCase, quote


class ResumeTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.now = 0.0
        self.policy = replace(self.policy, concurrency=1, verification_delays=(5, 5, 10),
                              fault_recovery_successes=1, fault_probe_interval=1, get_rps=100)
        self.boot()
        self.workflow.enqueue(self.task)

    def boot(self):
        if hasattr(self, "d"):
            self.d.close()
        self.restart()
        self.d = Dispatcher(self.workflow)
        self.addCleanup(self.d.close)

    def tick(self, at):
        self.now = at
        self.d.tick(at)
        self.d.drain()
        return self.workflow.get(self.task.request_id)

    def submit(self):
        self.tick(0)
        self.tick(0)
        self.upstream.modify_price.assert_called_once()

    def pause(self, at, domain="GET"):
        self.now = at
        self.d.faults.observe(domain, "DB_ERROR" if domain == "DB" else "AUTH", at)

    def resume(self, at, domain="GET"):
        self.now = at
        self.assertTrue(self.d.faults.allow(domain, at, probe=True))
        self.d.faults.observe(domain, "SUCCESS", at)

    def test_resume_races_timer(self):
        self.submit()
        starts = []

        def read(*args, **kwargs):
            starts.append(self.now)
            return quote("49.99")

        self.upstream.get_item.side_effect = read
        self.tick(5)
        self.pause(8)
        self.tick(8)
        self.boot()
        self.resume(308)
        state = self.tick(308)
        self.assertEqual((state.submission_t0, state.verification_deadline), (0, 360))
        self.assertEqual(state.verification_attempts, 2)
        self.tick(310)
        state = self.tick(320)
        self.assertEqual(starts, [5, 308, 320])
        self.assertIsNone(state.outcome)
        self.upstream.modify_price.assert_called_once()

    def test_union_and_two_intervals(self):
        self.submit()
        self.pause(1)
        self.pause(3, "DB")
        self.boot()
        self.resume(21, "DB")
        self.resume(25)
        state = self.tick(25)
        self.assertEqual(state.paused_seconds, 24)
        self.assertEqual(state.verification_attempts, 1)
        self.pause(26)
        self.resume(30)
        state = self.tick(30)
        self.assertEqual((state.paused_seconds, state.verification_deadline), (28, 88))
        self.assertEqual(state.verification_attempts, 2)

    def test_resume_reads_once_then_returns_to_schedule(self):
        self.submit()
        self.tick(5)
        self.tick(10)
        self.pause(11)
        self.resume(14)
        state = self.tick(14)
        self.assertEqual(state.verification_attempts, 3)
        self.assertEqual((state.outcome, state.next_attempt_at), (None, 33))

    def test_cap_before_submit(self):
        ControlStore(self.pool).set_paused(True, "ops")
        self.pause(0)
        self.upstream.get_item.side_effect = UpstreamError("offline", http_status=503)
        self.assertIsNone(self.tick(1799).outcome)
        state = self.tick(1800)
        self.assertEqual(state.outcome["status"], "FAILED")
        self.assertEqual(self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
                         ["data"]["execution_status"], "FAILED")
        self.upstream.modify_price.assert_not_called()

    def test_db_cap_after_submit(self):
        self.submit()
        self.pause(2, "DB")
        self.boot()
        self.resume(1802, "DB")
        state = self.tick(1802)
        self.assertEqual((state.outcome["status"], state.outcome["code"]), ("UNKNOWN", "SYSTEM_PAUSE_LIMIT"))
        self.assertEqual(state.verification_attempts, 0)
        # 商品已释放，但原审批不能再次使用。
        self.assertIsNone(self.pricing.store.listing_hold(self.task.normalized()[1], self.now, 60))
        again = replace(self.task, request_id="again")
        self.assertEqual(self.pricing.update_price(self.access, **asdict(again), dry_run=False)["code"], "APPROVAL_CONSUMED")
        self.upstream.modify_price.assert_called_once()

    def test_pause_limit_frees_a_submission_whose_receipt_was_never_saved(self):
        self.submit()
        self.direct("UPDATE executions SET status='SUBMITTING'")
        self.direct("UPDATE approval_executions SET stage='SUBMITTING', consumption='LOCKED'")
        self.pause(5)
        state = self.tick(1805)
        self.assertEqual((state.outcome["status"], state.outcome["code"]), ("UNKNOWN", "SYSTEM_PAUSE_LIMIT"))
        self.assertEqual(self.direct("SELECT status, occupied FROM executions")[0][:], ("UNKNOWN", 0))
        self.assertEqual(self.direct("SELECT stage, pending, consumption FROM approval_executions")[0][:],
                         ("UNKNOWN", 0, "CONSUMED"))

    def test_pause_limit_keeps_a_result_confirmed_meanwhile(self):
        self.submit()
        self.pause(5)
        self.tick(1804)
        self.upstream.get_item.return_value = quote("42.99")
        self.pricing.get_price(self.access, shop=self.task.shop, seller_sku=self.task.seller_sku,
                               marketplace=self.task.marketplace, request_id=self.task.request_id)
        self.assertEqual(self.tick(1805).outcome["status"], "CONFIRMED")

    def test_expired_before_outage_not_revived(self):
        self.submit()
        self.pause(61)
        self.resume(100)
        state = self.tick(100)
        self.assertEqual(state.outcome["status"], "UNKNOWN")
        self.assertEqual(state.paused_seconds, 0)

    def test_post_ready_timeout(self):
        self.tick(0)
        self.pause(1, "POST")
        self.resume(1801, "POST")
        self.assertEqual(self.tick(1801).outcome["status"], "FAILED")
        self.upstream.modify_price.assert_not_called()

    def test_result_recovery_preserves_payload(self):
        self.upstream.get_item.return_value = quote("42.99")
        body = self.tick(0).outcome
        self.pause(1, "RESULT")
        self.resume(1801, "RESULT")
        self.assertEqual(self.tick(1801).delivery_status, "DELIVERED")
        self.assertEqual(self.receiver.post.call_args.kwargs["json"], {**body, "status": "SUCCESS"})

    def test_normal_restart_and_manual_pause_do_not_extend(self):
        self.submit()
        ControlStore(self.pool).set_paused(True, "ops")
        self.boot()
        self.assertEqual(self.tick(4).verification_attempts, 0)
        state = self.tick(5)
        self.assertEqual((state.verification_deadline, state.paused_seconds), (60, 0))
        self.assertEqual(state.verification_attempts, 1)

    def test_waiting_for_quota_does_not_consume_resume(self):
        self.submit()
        self.pause(1)
        self.resume(5)
        self.d.limits.defer("GET", 30)
        self.assertEqual(self.tick(5).verification_attempts, 0)
        self.boot()
        self.assertEqual(self.tick(6).verification_attempts, 1)
        self.assertEqual(self.tick(9).verification_attempts, 1)

    def test_precheck_pause_not_added_to_verify_window(self):
        self.pause(0)
        self.resume(100)
        self.tick(100)
        state = self.tick(101)
        self.assertEqual(state.total_paused, 100)
        self.assertEqual((state.submission_t0, state.verification_deadline), (101, 161))
        self.assertEqual(state.paused_seconds, 0)

    def test_result_outage_does_not_delay_read(self):
        self.submit()
        self.pause(1, "RESULT")
        state = self.tick(5)
        self.assertEqual(state.verification_attempts, 1)
        self.assertEqual(state.paused_seconds, 0)

    def test_db_still_down_records_pending_limit(self):
        import pymysql
        from unittest.mock import patch
        self.pause(0, "DB")
        with patch.object(self.workflow.store.pool, "acquire", side_effect=pymysql.err.OperationalError()):
            self.tick_db_only(1800)
            self.tick_db_only(1801)
        events = self.d.faults.store.events
        self.assertEqual(sum(e["outcome"] == "RECONCILE_REQUIRED" for e in events), 1)
        self.boot()
        self.assertEqual(self.tick(1802).outcome["status"], "FAILED")
        self.upstream.modify_price.assert_not_called()

    def tick_db_only(self, at):
        self.now = at
        self.assertEqual(self.d.tick(at), 0)
