import pymysql
from contextlib import closing
from dataclasses import replace
from unittest.mock import patch

from integrations.sp_http import UpstreamError
from mcp_server.settings import _policy
from pricing.dispatch import Dispatcher
from pricing.fault_store import FaultStore
from pricing.faults import FaultController
from pricing.db.tx import tx
from test_workflow import WorkflowCase, response


class Domains(WorkflowCase):
    def controller(self, **kw):
        return FaultController(FaultStore(self.local_dir / "faults", "offline"), replace(self.policy, **kw))

    def test_independent_circuits(self):
        c = self.controller()
        for domain in ("GET", "POST"):
            for n in range(4):
                c.observe(domain, "5XX", n)
            self.assertTrue(c.allow(domain, 4))
            c.observe(domain, "5XX", 4)
            self.assertFalse(c.allow(domain, 5))
        c = self.controller()
        self.assertFalse(c.allow("GET", 33, probe=True))
        for t in (34, 64):
            self.assertTrue(c.allow("GET", t, probe=True))
            self.assertFalse(c.allow("GET", t, probe=True))
            c.observe("GET", "SUCCESS", t)
        self.assertTrue(c.allow("GET", 65))
        self.assertFalse(c.allow("POST", 65))
        self.upstream.modify_price.assert_not_called()

    def test_streak_and_restart(self):
        c = self.controller(fault_timeout_threshold=2, fault_5xx_threshold=2)
        for i, outcome in enumerate(("5XX", "TIMEOUT", "429", "5XX", "ITEM", "TIMEOUT", "SUCCESS", "TIMEOUT")):
            c.observe("RESULT", outcome, i)
            self.assertTrue(c.allow("RESULT", i))
        c.observe("RESULT", "TIMEOUT", 8)
        for t, outcome in ((38, "SUCCESS"), (68, "TIMEOUT"), (98, "SUCCESS")):
            self.assertTrue(c.allow("RESULT", t, probe=True))
            c.observe("RESULT", outcome, t)
        state = self.controller().store.snapshot()["RESULT"]
        self.assertEqual((state["opened_at"], state["successes"], state["first_failure"]), (8, 1, 7))
        self.assertFalse(c.allow("RESULT", 99))
        c.observe("POST", "AUTH", 100)
        self.assertFalse(c.allow("POST", 100))

    def start(self):
        self.workflow._policy = replace(self.policy, concurrency=1, fault_5xx_threshold=2)
        self.d = Dispatcher(self.workflow)
        self.addCleanup(self.d.close)
        return self.d.faults

    def step(self, seconds=0):
        self.now += seconds
        self.d.tick(self.now)
        self.d.drain()

    def test_real_post_only(self):
        c = self.start()
        c.observe("POST", "AUTH", self.now)
        self.step(30)
        self.upstream.modify_price.assert_not_called()
        self.workflow.enqueue(self.task)
        self.step()
        self.upstream.modify_price.side_effect = UpstreamError("timeout", timed_out=True)
        self.step()
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "UNKNOWN")
        self.step(31)
        self.upstream.modify_price.assert_called_once()
        self.assertFalse(c.allow("POST", self.now))

    def test_result_isolated(self):
        c = self.start()
        c.observe("RESULT", "AUTH", self.now)
        self.workflow.enqueue(self.task)
        self.step()
        self.step()
        self.upstream.modify_price.assert_called_once()
        self.step(61)
        self.receiver.post.return_value = response(503)
        self.step()
        self.receiver.post.assert_called_once()
        self.assertFalse(c.allow("RESULT", self.now))
        self.assertTrue(c.allow("GET", self.now))

    def test_database_probe_and_replay(self):
        c = self.start()
        self.workflow.enqueue(self.task)
        c.observe("DB", "DB_ERROR", self.now)
        self.step(29)
        self.upstream.get_item.assert_not_called()
        with patch.object(self.workflow.store.pool, "acquire", side_effect=pymysql.err.OperationalError()):
            self.step(1)
        self.step(30)
        self.assertFalse(c.allow("DB", self.now))
        self.step(30)
        self.assertTrue(c.allow("DB", self.now))
        self.upstream.get_item.assert_called_once()

    def test_journal_survives_a_database_outage_and_restart(self):
        """数据库不可用时故障事实仍写入本地日志；重启后状态不丢，数据库恢复后补写。"""
        self.pool.close()
        self.controller().observe("DB", "DB_ERROR", 5)
        restarted = self.controller()
        self.assertFalse(restarted.allow("DB", 6))
        self.pool = self.new_pool()
        self.assertTrue(restarted.store.probe_database(self.pool))
        self.assertEqual(self.direct("SELECT COUNT(*) FROM fault_facts"), ((1,),))

    def test_config(self):
        for key in ("FAULT_5XX_THRESHOLD", "FAULT_TIMEOUT_THRESHOLD", "FAULT_PROBE_INTERVAL_SECONDS",
                    "FAULT_RECOVERY_SUCCESSES", "FAULT_MAX_PAUSE_SECONDS"):
            for value in ("0", "nan", "-1", "inf"):
                with self.assertRaises(ValueError):
                    _policy({key: value})

    def test_get_only_probes_and_recovers(self):
        c = self.start()
        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = UpstreamError("server", http_status=503)
        self.step()
        self.step(2)
        self.assertFalse(c.allow("GET", self.now))
        self.upstream.get_item.side_effect = None
        self.step(29)
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.step(1)
        self.step(30)
        self.assertTrue(c.allow("GET", self.now))
        self.upstream.modify_price.assert_not_called()
        self.assertEqual(self.workflow.get(self.task.request_id).submission_attempts, 2)

    def test_corrupt_log_stops_submissions(self):
        c = self.controller()
        c.observe("GET", "AUTH", 1)
        next(c.store.files.root.glob("fault-*.json")).write_bytes(b"partial")
        with self.assertLogs("pricing.fault_store", level="CRITICAL"):
            recovered = self.controller()
        self.assertFalse(recovered.allow("POST", 100))

    def test_shorter_config_and_probe_exclusion(self):
        c = self.controller(fault_5xx_threshold=2, fault_probe_interval=3, fault_recovery_successes=1)
        for t in (1, 2):
            c.observe("POST", "5XX", t)
        self.assertFalse(c.allow("POST", 4, probe=True))
        self.assertTrue(c.allow("POST", 5, probe=True))
        c.observe("POST", "SUCCESS", 6, probe=False)
        self.assertFalse(c.allow("POST", 6))
        c.observe("POST", "SUCCESS", 7, probe=True)
        self.assertTrue(c.allow("POST", 7))

    def test_interrupted_probe_is_not_a_success(self):
        c = self.controller()
        c.observe("POST", "AUTH", 1)
        self.assertTrue(c.allow("POST", 31, probe=True))
        c.observe("POST", "SUCCESS", 31)
        self.assertTrue(c.allow("POST", 61, probe=True))
        c = self.controller()
        self.assertFalse(c.allow("POST", 62, probe=True))
        self.assertTrue(c.allow("POST", 91, probe=True))
        c.observe("POST", "SUCCESS", 91)
        self.assertFalse(c.allow("POST", 92))

    def test_lost_mount_before_post(self):
        c = self.start()
        self.workflow.enqueue(self.task)
        self.step()
        self.assertIsNotNone(self.workflow.get(self.task.request_id).post_epoch)
        (c.store.files.root / ".volume-id").write_text("wrong", encoding="utf8")
        with self.assertLogs("pricing.fault_store", level="CRITICAL"):
            self.step()
        self.upstream.modify_price.assert_not_called()
        self.assertTrue(c.store.unsafe)

    def test_database_facts_are_replayed_once(self):
        c = self.start()
        c.observe("DB", "DB_ERROR", self.now)
        self.step(30)
        self.step(30)
        self.step()
        with tx(self.pool) as db:
            seqs = db.execute("SELECT seq FROM fault_facts ORDER BY seq").fetchall()
        self.assertEqual(seqs, [(i+1,) for i in range(len(c.store.events))])
