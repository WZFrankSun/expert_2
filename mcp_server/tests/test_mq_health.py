import asyncio
import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from starlette.applications import Starlette
from starlette.testclient import TestClient

from mcp_server.admin import main
from mcp_server.monitoring import monitoring_routes
from mq.health import read_snapshot, write_snapshot

from mq.health import Health


class HealthTests(unittest.TestCase):
    def test_degraded_and_unavailable(self):
        health = Health()
        self.assertEqual(health.snapshot(100).state, "UNAVAILABLE")
        health.observe(100, {0: None, 1: "BACKOFF"}, last_poll=100)
        self.assertEqual(health.snapshot(100).state, "DEGRADED")
        health.observe(101, {0: "MANUAL", 1: "BACKOFF"}, last_poll=101)
        self.assertEqual(health.snapshot(101).state, "UNAVAILABLE")

    def setUp(self):
        self.health = Health()
        self.headers = {"Authorization": "Bearer internal"}
        self.client = self.enterContext(TestClient(Starlette(routes=monitoring_routes(self.health, "internal"))))
        self.enterContext(patch("mcp_server.monitoring.time", return_value=100))

    def status(self):
        live = self.client.get("/health/live", headers=self.headers)
        ready = self.client.get("/health/ready", headers=self.headers)
        return live.status_code, ready.status_code, ready.json()["state"]

    def test_idle_partial_and_dependencies(self):
        self.assertEqual(self.status(), (200, 503, "UNAVAILABLE"))
        for flags in (dict(database_ok=False), dict(authenticated=False), dict(running=False)):
            self.health.observe(99, {0: None}, last_poll=99, **flags)
            self.assertEqual(self.status(), (200, 503, "UNAVAILABLE"))
        self.health.observe(99, {0: None, 1: "MANUAL"}, last_poll=99)
        self.assertEqual(self.status(), (200, 200, "DEGRADED"))
        self.health.observe(100, {0: None, 1: None}, last_poll=100)
        self.assertEqual(self.status(), (200, 200, "HEALTHY"))
        self.assertEqual(self.health.snapshot(100).partitions[1].recovered_at, 100)
        self.assertEqual(self.health.snapshot(130).state, "UNAVAILABLE")

    def test_auth(self):
        for path in ("/health/live", "/health/ready", "/metrics"):
            for headers in ({}, {"Authorization": "Bearer wrong"}):
                result = self.client.get(path + "?token=internal", headers=headers)
                self.assertEqual((result.status_code, result.content), (401, b""))
        with self.assertRaises(ValueError):
            monitoring_routes(self.health, "")

    def test_metrics_and_redaction(self):
        h = self.health
        h.observe(95, {1: None, 2: "secret-sku"}, last_poll=94)
        h.lag(1, 12, 20, 99)
        h.lag(2, None, 10, 99)
        for event in ("DLQ_ACK", "DLQ_ACK", "REBALANCE", "COMMIT_FAILED"):
            h.record(event, 99)
        h.backlog(pending=1, failed=2, oldest_at=90, unique_dlq=1)
        response = self.client.get("/metrics", headers=self.headers)
        self.assertIn("text/plain", response.headers["content-type"])
        for sample in ('kafka_partition_lag{partition="1"} 8.0',
                       'kafka_partition_lag{partition="2"} NaN',
                       'kafka_health{state="DEGRADED"} 1.0',
                       'kafka_events_total{event="DLQ_ACK"} 2.0',
                       'kafka_unique_dlq 1.0', 'kafka_notice_oldest_seconds 10.0',
                       'kafka_heartbeat_observable 0.0'):
            self.assertIn(sample, response.text)
        self.assertNotIn("secret-sku", response.text)
        self.assertNotIn("internal", response.text)
        h.observe(130, {1: None}, last_poll=130)
        self.assertIsNone(h.snapshot(130).partitions[1].lag)
        self.assertEqual(h.snapshot(130).state, "DEGRADED")

    def test_alert_dedup(self):
        with self.assertLogs("mq.health", level="INFO") as logs:
            for _ in range(5):
                self.health.failure(1, "secret-sku")
            self.health.recovered(1)
        self.assertEqual([r.levelname for r in logs.records], ["CRITICAL", "INFO"])
        self.assertNotIn("secret-sku", str(logs.output))

    def test_read_only_status(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.sqlite"
            with self.assertRaises(sqlite3.OperationalError):
                read_snapshot(path, 100)
            self.assertFalse(path.exists())
            self.health.observe(90, {0: "secret-sku", 1: None}, last_poll=90)
            write_snapshot(path, self.health.snapshot(100))
            before = path.read_bytes()
            self.assertNotIn(b"secret-sku", before)
            out = io.StringIO()
            with patch.dict(os.environ, {"MCP_DB_PATH": str(path)}, clear=True), redirect_stdout(out):
                self.assertEqual(main(["kafka-status"]), 1)
            self.assertTrue(json.loads(out.getvalue())["stale"])
            self.assertEqual(before, path.read_bytes())


class PersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_unavailable_store_keeps_memory(self):
        h = Health()
        h.observe(100, {1: None}, last_poll=100)
        with patch("mq.health.write_snapshot", side_effect=OSError), self.assertLogs("mq.health"):
            task = asyncio.create_task(h.persist("unused"))
            try:
                async with asyncio.timeout(2):
                    while h.storage_ok:
                        await asyncio.sleep(.01)
                self.assertEqual(h.snapshot(100).state, "DEGRADED")
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_background_lag_sampling(self):
        h = Health()
        consumer = Mock()
        consumer.states = {("topic", 0): Mock(phase="PROCESSING"),
                           ("topic", 1): Mock(phase="ASSIGNED")}
        transport = consumer.transport
        transport.clock.return_value = 50
        transport.last_poll = 49
        transport.positions = AsyncMock(side_effect=[(5, 2, 9), TimeoutError()])
        with patch("mq.health.time", return_value=200):
            await h.sample(consumer, running=True, database_ok=True, authenticated=True)
        s = h.snapshot(200)
        self.assertEqual(s.last_poll, 199)
        self.assertEqual(s.state, "HEALTHY")
        self.assertEqual(s.partitions[0].lag, 4)
        self.assertIsNone(s.partitions[1].lag)
        self.assertEqual(s.partitions[1].sampled_at, 200)

    async def test_periodic_snapshot(self):
        h = Health()
        h.observe(95, {1: None}, last_poll=95)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "status.sqlite"
            with patch("mq.health.time", return_value=100):
                task = asyncio.create_task(h.persist(path))
                try:
                    async with asyncio.timeout(2):
                        while True:
                            try:
                                data = read_snapshot(path, 100)
                                break
                            except (sqlite3.OperationalError, RuntimeError):
                                await asyncio.sleep(.01)
                    self.assertEqual(data["state"], "HEALTHY")
                finally:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
