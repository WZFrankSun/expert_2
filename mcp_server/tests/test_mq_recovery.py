"""Crash recovery at the boundary between the consumer and the pricing workflow."""
import asyncio
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from importlib.util import find_spec
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock, Mock, patch

from integrations.sp_http import UpstreamError
from mcp_server.tools import call_pricing_tool
from mq.consumer import ConsumerLoop, KafkaRuntime
from mq.contract import decode
from mq.ingress import Ingress
from dbcase import MySQLTestCase
from mq_fakes import ACCESS, SOURCE, TASK, TP, Broker, Env, Trace, notices_at, record, run_case, service_at
from test_update import quote


class RecoveryTests(MySQLTestCase):
    def case(self, fault):
        # 每个故障场景都从全新的库状态和全新的本地目录开始，与原来每次新建 SQLite 文件等价。
        self.reset_data()
        with tempfile.TemporaryDirectory() as root:
            return run_case(fault, Env(self.pool, Path(root)))

    def test_restart_matrix(self):
        for fault in ("rollback", "db_unavailable", "commit_timeout", "ack_lost"):
            with self.subTest(fault=fault):
                trace = self.case(fault)
                self.assertIn(fault, trace.events)
                self.assertEqual(trace.checkpoint, (1 if fault == "ack_lost" else 0,
                                                    0 if fault in ("rollback", "db_unavailable") else 1))
                self.assertEqual((trace.offset, trace.tasks, trace.amazon_posts), (1, 1, 1))
                self.assertEqual(trace.results, ["SUCCESS"])
                self.assertEqual(trace.events.count("recover"), 2)
                self.assertLess(trace.events.index("durable"), trace.events.index("commit"))

    @unittest.skipUnless(find_spec("pricing.notices"), "requires P1 notice modules")
    def test_isolation_and_restart(self):
        for fault in ("no_ack", "before_event", "notice_saved", "received", "disk_full",
                      "permission", "incomplete", "corrupt", "spooled", "transfer", "conflict"):
            with self.subTest(fault=fault):
                trace = self.case(fault)
                self.assertIn(fault, trace.events)
                self.assertEqual(trace.checkpoint, (int(fault in ("received", "transfer")), 0))
                self.assertEqual((trace.tasks, trace.amazon_posts, trace.results), (0, 0, []))
                self.assertEqual(len(set(trace.dlq)), 1)
                self.assertEqual(len(trace.dlq), 1 if fault in ("no_ack", "received", "transfer") else 2)
                if fault in ("no_ack", "before_event", "permission", "disk_full", "incomplete"):
                    self.assertEqual(trace.notice_states[0], {})
                if fault == "corrupt":
                    self.assertEqual((trace.offset, trace.notifications), (0, []))
                    continue
                self.assertEqual(trace.offset, int(fault != "conflict"))
                if fault == "conflict":
                    self.assertIn("MANUAL", trace.events)
                self.assertEqual(len(trace.notifications), 2 if fault == "received" else 1)
                self.assertEqual(len(set(trace.notifications)), 1)
                self.assertEqual(set(trace.inbox), set(trace.dlq))
                self.assertEqual(json.loads(trace.notifications[0])["request_id"], "r")
                if fault in ("spooled", "conflict", "transfer"):
                    self.assertIn("SPOOLED", trace.events)
                    self.assertEqual(trace.events.count("pending"), 1)
                    self.assertEqual(trace.events[-1], "clear")
                if fault == "spooled":
                    self.assertIn("DUPLICATE_SPOOL", trace.events)
                if fault == "notice_saved":
                    self.assertIn("DUPLICATE_DB", trace.events)
                if fault == "received":
                    self.assertEqual(trace.notice_states[0], {"SENDING": 1})
                self.assertEqual(trace.notice_states[-1], {})


    @unittest.skipUnless(find_spec("pricing.notice_delivery"), "requires P1 sender")
    def test_lifespan_under_saturated_sender(self):
        from starlette.testclient import TestClient
        from integrations.result_http import DeliveryAttempt
        from mcp_server.server import build_app
        from mcp_server.settings import Settings
        from mq.settings import KafkaSettings
        from pricing.notice_delivery import NoticeWorker
        from pricing.notices import NoticeEvent

        env = self.env()
        trace, upstream = Trace(), Mock()
        upstream.get_item.return_value = quote("42.99")
        workflow = service_at(env, trace, upstream)
        notices = notices_at(env, trace)
        blocked, release, progress, done = Event(), Event(), Event(), Event()
        settings = Settings("127.0.0.1", 8012, ("testserver",), (), "client", ACCESS,
                            "https://listing.invalid", "test", self.params(), workflow_policy=workflow._policy,
                            kafka=KafkaSettings(SOURCE, "test", "dead", {}), monitoring_token="observe",
                            registered_offsets=((0, 0), (1, 0)), local_dir=env.local_dir)

        def slow(payload):
            blocked.set()
            if not release.wait(8):
                raise TimeoutError()
            return DeliveryAttempt(True, False)

        sender = NoticeWorker(notices.store, "dev", Mock(send=slow), concurrency=1)
        runtime = KafkaRuntime(settings, notices=(notices, NoticeEvent), sender=sender)
        transport, dlq = Mock(), AsyncMock()
        transport.clock.return_value = transport.last_poll = 100
        transport.positions = AsyncMock(return_value=(0, 0, 1))
        transport.stop = AsyncMock()
        sent, commits, beats = set(), [], []

        async def start(loop):
            await loop.assigned({TP, ("prices", 1)})

        async def poll(timeout_ms):
            await asyncio.sleep(.005)
            if not sent:
                sent.add(0)
                return record(False, request_id="bad")
            if blocked.is_set() and not release.is_set():
                beats.append(1)
                if len(beats) == 3:
                    progress.set()
                if 1 not in sent:
                    sent.add(1)
                    return replace(record(), partition=1)
            return None

        async def commit(tp, offset, epoch):
            commits.append((tp[1], offset))
            if len(commits) == 2:
                done.set()

        transport.start, transport.poll, transport.commit = start, poll, commit
        app = build_app(settings, workflow=workflow, kafka_runtime=runtime)
        with patch("mq.consumer.KafkaTransport", return_value=transport), patch(
                "mq.consumer.KafkaDlq", return_value=dlq), TestClient(app) as client:
            try:
                self.assertTrue(blocked.wait(4))
                self.assertTrue(progress.wait(2))
                self.assertTrue(done.wait(2))
                self.assertCountEqual(commits, [(0, 1), (1, 1)])
                self.assertIsNotNone(workflow.get("r"))
                self.assertEqual(client.get("/health/live", headers={"Authorization": "Bearer observe"}).status_code, 200)
                self.assertEqual(runtime.health.events["ENQUEUED"], 1)
            finally:
                release.set()
        dlq.publish.assert_awaited_once()
        transport.stop.assert_awaited_once()
        upstream.modify_price.assert_not_called()


class SharedExecutionTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.trace = Trace()
        self.upstream = Mock()
        self.upstream.get_item.return_value = quote("49.99")
        self.upstream.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
        self.workflow = service_at(self.env(), self.trace, self.upstream)
        self.workflow.service.store.recover_on_start()
        self.executor = self.enterContext(ThreadPoolExecutor(3))

    def consume(self, message):
        async def step():
            broker = Broker(self.trace, message, "")
            ingress = Ingress(self.workflow, None, None, executor=self.executor)
            loop = ConsumerLoop(broker, ingress, probe=Mock())
            await loop.assigned({TP})
            await loop.step()
            await asyncio.gather(*tuple(loop._workers.values()))
            await asyncio.wait_for(loop.revoked({TP}), 5)

        asyncio.run(step())
        self.assertEqual(self.trace.offset, 1)

    def update(self, **changes):
        """绕过队列直接执行，用于核对领取规则。"""
        args = json.loads(record(**changes).value) | {"dry_run": False}
        return self.workflow.service.update_price(ACCESS, **args)["code"]

    def mcp(self, **changes):
        args = json.loads(record(**changes).value) | {"dry_run": False}
        return call_pricing_tool(self.workflow.service, ACCESS, "update_amazon_listing_price",
                                 args, self.workflow).structuredContent["code"]

    def test_concurrent_mcp_and_kafka(self):
        entered, release = Event(), Event()

        def slow(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError()
            return quote("49.99")

        self.consume(record())
        self.upstream.get_item.side_effect = slow
        future = self.executor.submit(self.workflow.run_once)
        try:
            self.assertTrue(entered.wait(3))
            self.assertEqual(self.mcp(request_id="other", approval_id="new"), "OK")
        finally:
            release.set()
        self.assertTrue(future.result(5))
        self.assertTrue(self.workflow.run_once())  # 同商品的后一条排队等待，不并行提交
        self.assertIsNone(self.workflow.get("other").outcome)
        self.upstream.modify_price.assert_called_once()

    def test_dlq_timeout_only_pauses_failed_partition(self):
        async def step():
            broker = Mock()
            broker.poll = AsyncMock(side_effect=[record(False), replace(record(), partition=1)])
            broker.commit = AsyncMock()
            dlq, events = AsyncMock(), AsyncMock()
            dlq.publish.side_effect = TimeoutError()
            ingress = Ingress(self.workflow, dlq, events, executor=self.executor)
            loop = ConsumerLoop(broker, ingress, probe=AsyncMock())
            await loop.assigned({TP, ("prices", 1)})
            for _ in range(2):
                await loop.step()
                await asyncio.gather(*tuple(loop._workers.values()))
            self.assertEqual(loop.states[TP].phase, "BACKOFF")
            self.assertEqual(loop.states[("prices", 1)].confirmed, 1)
            events.persist.assert_not_awaited()
            dlq.publish.assert_awaited_once()
            broker.commit.assert_awaited_once_with(("prices", 1), 1, 2)

        asyncio.run(step())
        self.assertIsNotNone(self.workflow.get("r"))
        self.upstream.modify_price.assert_not_called()

    def test_uk_gb_replay(self):
        uk = replace(record(marketplace="UK"), key=b"H4-A1|GB|DEMO-SKU")
        self.consume(uk)
        gb = replace(record(marketplace="GB"), key=uk.key)
        self.assertFalse(self.workflow.enqueue(decode(gb)).newly_enqueued)
        self.assertEqual(self.workflow.get("r").task.marketplace, "GB")

    def test_exhausted_precheck(self):
        self.consume(record())
        self.upstream.get_item.side_effect = UpstreamError("timeout")
        for now in (100, 102, 107, 117):
            self.trace.now = now
            self.assertTrue(self.workflow.run_once())
        self.assertIsNotNone(self.workflow.get("r").outcome)
        self.upstream.modify_price.assert_not_called()
        self.upstream.get_item.side_effect = None
        self.assertEqual(self.update(request_id="retry"), "PRICE_UPDATE_SUBMITTED")
        self.upstream.modify_price.assert_called_once()

    def test_crash_before_post(self):
        self.crash(False)

    def test_crash_after_post(self):
        self.crash(True)

    def crash(self, posted):
        self.consume(record())
        target = self.upstream if posted else self.workflow.service
        name = "modify_price" if posted else "_submit"
        with patch.object(target, name, side_effect=SystemExit) as stopped:
            with self.assertRaises(SystemExit):
                self.workflow.run_once()
            stopped.assert_called_once()
        self.workflow = service_at(self.env(), self.trace, self.upstream)
        store = self.workflow.service.store
        store.recover_on_start()
        row = self.direct("SELECT stage, consumption FROM approval_executions WHERE request_id='r'")[0]
        self.assertEqual(tuple(row), ("UNKNOWN", "LOCKED"))
        self.assertEqual(self.update(request_id="new", approval_id="new"), "LISTING_BUSY")
        self.upstream.get_item.return_value = quote("42.99")
        self.workflow.service.get_price(ACCESS, shop=TASK.shop, marketplace=TASK.marketplace,
                                        seller_sku=TASK.seller_sku, request_id="r")
        self.assertEqual(self.update(request_id="again"), "APPROVAL_CONSUMED")
        self.upstream.modify_price.assert_not_called()

    @unittest.skipUnless(find_spec("pricing.control_store"), "requires P1 pause control")
    def test_paused_claim_resume(self):
        from pricing.control_store import ControlStore

        control = ControlStore(self.pool)
        control.set_paused(True, "offline")
        self.consume(record())
        self.workflow.run_once()
        self.upstream.modify_price.assert_not_called()
        control.set_paused(False, "offline")
        self.assertTrue(self.workflow.run_once())
        self.upstream.modify_price.assert_called_once()

    @unittest.skipUnless(find_spec("pricing.outcomes"), "requires P1 task cancellation")
    def test_cancelled_task_replay(self):
        from pricing.operations import TaskAdmin

        self.consume(record())
        admin = TaskAdmin(self.workflow.service, ACCESS, can_resend=True, clock=lambda: self.trace.now)
        result = admin.cancel(["r"], "offline", "withdraw")
        self.assertEqual(result[0]["operation_result"], "CANCELLED")
        self.assertFalse(self.workflow.enqueue(TASK).newly_enqueued)
        self.workflow.run_once()
        self.upstream.modify_price.assert_not_called()
