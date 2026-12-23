import asyncio
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from starlette.testclient import TestClient

from dbcase import MySQLTestCase
from mcp_server.server import build_app
from mcp_server.settings import load_settings
from mq.consumer import KafkaRuntime
from mq.contract import Record
from pricing.service import PricingService
from pricing.db.instance_lock import InstanceLock, LockNotAcquired


class LifespanTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.root / ".volume-id").write_text("test-volume", encoding="utf8")  # 启动校验要求目录已按标识准备好
        self.registration = self.root / "source.json"
        self.registration.write_text(json.dumps(dict(source_id="dev", topic_instance_id="v1",
                                                     topic="prices", group_id="test", offsets={"0": 2})))
        self.env = dict(SP_BASE_URL="https://invalid.example", SP_API_KEY="test",
                        MCP_CLIENT_ID="test", MCP_CLIENT_TOKEN="client",
                        **self.db_env(), WORKFLOW_ENABLED="true",
                        MCP_READ_ENABLED="true", MCP_WRITE_ENABLED="true",
                        MCP_ALLOWED_SHOPS="H4-A1", MCP_ALLOWED_MARKETPLACES="FR",
                        KAFKA_ENABLED="true", KAFKA_TOPIC="prices", KAFKA_GROUP_ID="test",
                        KAFKA_SOURCE_ID="dev", KAFKA_TOPIC_INSTANCE_ID="v1",
                        KAFKA_DLQ_TOPIC="dead", KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
                        KAFKA_LOCAL_TEST="true", KAFKA_SECURITY_PROTOCOL="PLAINTEXT",
                        KAFKA_REGISTRATION_FILE=str(self.registration),
                        NOTICE_SPOOL_DIR=str(self.root), NOTICE_VOLUME_ID="test-volume",
                        MONITORING_ENABLED="true", MONITORING_TOKEN="observe")
        self.settings = load_settings(self.env)
        self.store = self.execution_store()
        self.service = PricingService(Mock(), self.store)

    def test_shared_service_and_shutdown(self):
        runtime = KafkaRuntime(self.settings)
        order = []

        async def run():
            order.append("run")
            await asyncio.Event().wait()

        async def drain():
            order.append("drain")
            with self.assertRaises(LockNotAcquired):  # 此时仍持有单活实例锁，不能被第二个实例拿走
                InstanceLock(self.settings.mysql, "serving").acquire()

        runtime.run, runtime.drain = run, drain
        app = build_app(self.settings, self.service, kafka_runtime=runtime)
        with patch.object(self.store, "recover_on_start", wraps=self.store.recover_on_start) as recover:
            with TestClient(app) as client:
                self.assertIs(runtime.workflow.service, self.service)
                self.assertIs(runtime.workflow, app.state.workflow)
                self.assertEqual(client.get("/health/live").status_code, 401)
                self.assertEqual(client.get("/metrics", headers={"Authorization": "Bearer client"}).status_code, 401)
                self.assertEqual(client.get("/health/live", headers={"Authorization": "Bearer observe"}).status_code, 200)
                recover.assert_called_once()
        self.assertEqual(order, ["run", "drain"])
        released = InstanceLock(self.settings.mysql, "serving")
        released.acquire()  # 应用退出后实例锁已释放
        released.release()

    def test_one_sender_and_shared_notice_store(self):
        from pricing.notices import NoticeEvent

        cfg = load_settings(self.env | dict(
            EXCEPTION_CALLBACK_ENABLED="true", EXCEPTION_CALLBACK_URL="https://notice.invalid/exception",
            EXCEPTION_CALLBACK_TOKEN="notice-token", EXCEPTION_SUCCESS_CODE="0"))
        with self.assertRaisesRegex(ValueError, "one exception sender"):
            build_app(cfg, self.service, kafka_runtime=KafkaRuntime(cfg, notices=(Mock(), dict), sender=Mock()))

        runtime = KafkaRuntime(cfg)
        order = []

        async def run():
            await asyncio.Event().wait()

        async def drain():
            order.append("drain")

        runtime.run, runtime.drain = run, drain
        app = build_app(cfg, self.service, kafka_runtime=runtime)
        worker = app.state.notice_worker
        ingress, factory = runtime.notices
        self.assertIsNone(runtime.sender)
        self.assertIs(factory, NoticeEvent)
        self.assertIs(ingress.store, worker.store)
        self.assertEqual((ingress.files.root, ingress.files.volume_id), (cfg.spool_dir, cfg.volume_id))

        async def notice_run():
            try:
                await asyncio.Event().wait()
            finally:
                order.append("notice-stop")

        worker.run = notice_run
        with TestClient(app):
            pass
        self.assertEqual(order, ["drain", "notice-stop"])

    def test_requirements(self):
        for key, value in (("WORKFLOW_ENABLED", "false"), ("MCP_WRITE_ENABLED", "false"),
                           ("MCP_ALLOWED_SHOPS", ""), ("MCP_ALLOWED_MARKETPLACES", ""),
                           ("MONITORING_TOKEN", "client"), ("MONITORING_ENABLED", "false"),
                           ("KAFKA_TOPIC_INSTANCE_ID", "v2"), ("NOTICE_SPOOL_DIR", "relative"),
                           ("KAFKA_REGISTRATION_FILE", "missing.json")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                load_settings(self.env | {key: value})

    def test_disabled_never_builds_kafka(self):
        with patch("mcp_server.server.KafkaRuntime") as runtime:
            for workflow in ("false", "true"):
                cfg = load_settings(self.env | {"KAFKA_ENABLED": "false", "WORKFLOW_ENABLED": workflow})
                with TestClient(build_app(cfg, self.service)) as client:
                    self.assertEqual(client.get("/health/live").status_code, 404)
            runtime.assert_not_called()

    def test_volume_failure_leaves_monitoring_available(self):
        ingress = Mock()
        checked = threading.Event()

        def fail():
            checked.set()
            raise OSError("sensitive-example")

        ingress.files.check.side_effect = fail
        runtime = KafkaRuntime(self.settings, notices=(ingress, dict))
        app = build_app(self.settings, self.service, kafka_runtime=runtime)
        with patch("mq.consumer.KafkaDlq") as dlq, self.assertLogs("mq.consumer") as logs:
            with TestClient(app) as client:
                self.assertTrue(checked.wait(2))
                headers = {"Authorization": "Bearer observe"}
                self.assertEqual(client.get("/health/live", headers=headers).status_code, 200)
                self.assertEqual(client.get("/health/ready", headers=headers).status_code, 503)
            dlq.assert_not_called()
        self.assertNotIn("sensitive-example", str(logs.output))

    def test_stop_after_pending_notice_write(self):
        entered, release = threading.Event(), threading.Event()
        order = []
        ingress = Mock()
        ingress.store.backlog.return_value = {"PENDING": 1}

        def save(event):
            entered.set()
            if not release.wait(3):
                raise TimeoutError()
            order.append("saved")
            return "STORED"

        ingress.save.side_effect = save
        runtime = KafkaRuntime(self.settings, notices=(ingress, dict))
        self.assertIsNone(runtime._registration(("prices", 1)))
        app = build_app(self.settings, self.service, kafka_runtime=runtime)
        transport, dlq = Mock(), AsyncMock()
        transport.clock.return_value = transport.last_poll = 100
        transport.positions = AsyncMock(return_value=(2, 0, 3))
        record = Record(self.settings.kafka.source, 0, 2, None, b'{"request_id":"r"}', 100000)

        async def start(loop):
            await loop.assigned({("prices", 0)})

        async def poll(timeout):
            if not entered.is_set() and not transport.pause.called:
                return record
            await asyncio.Event().wait()

        transport.start = start
        transport.poll = poll
        transport.commit = AsyncMock(side_effect=lambda *args: order.append("commit"))
        transport.stop = AsyncMock(side_effect=lambda: order.append("consumer"))
        dlq.stop.side_effect = lambda: order.append("producer")
        with patch("mq.consumer.KafkaDlq", return_value=dlq), patch(
                "mq.consumer.KafkaTransport", return_value=transport):
            with TestClient(app):
                self.assertTrue(entered.wait(2))
                # Release only when shutdown has begun.
                original = runtime.drain

                async def drain():
                    asyncio.get_running_loop().call_later(.03, release.set)
                    await original()

                runtime.drain = drain
        self.assertEqual(order, ["saved", "commit", "consumer", "producer"])
        ingress.reconcile.assert_called_with("dev")
        dlq.publish.assert_awaited_once()
        transport.commit.assert_awaited_once_with(("prices", 0), 3, 1)
        self.assertEqual(runtime.health.events["DLQ_ACK"], 1)
        self.assertEqual(runtime.health.snapshot(100).state, "UNAVAILABLE")

    def test_registration_is_independent_of_runtime_configuration(self):
        cfg = load_settings(self.env | {"KAFKA_DLQ_TOPIC": "other"})
        with self.assertRaises(ValueError):
            build_app(self.settings, self.service, kafka_runtime=KafkaRuntime(cfg))

    def test_default_runtime_bootstrap_failure(self):
        # The default runtime uses the P1 ingress injected by build_app on the provisioned volume.
        dlq = AsyncMock()
        dlq.start.side_effect = PermissionError("test-only")
        stopped = threading.Event()
        dlq.stop.side_effect = stopped.set
        with patch("mq.consumer._shared_notices") as factory, patch(
                "mq.consumer.KafkaDlq", return_value=dlq), patch("mq.consumer.KafkaTransport") as transport:
            with self.assertLogs("mq.consumer"), TestClient(build_app(self.settings, self.service)) as client:
                self.assertTrue(stopped.wait(2))
                ready = client.get("/health/ready", headers={"Authorization": "Bearer observe"})
                self.assertEqual((ready.status_code, ready.json()["state"]), (503, "UNAVAILABLE"))
            factory.assert_not_called()
            transport.assert_not_called()
            dlq.stop.assert_awaited_once()
