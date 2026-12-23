"""One serving instance owns recovery, the notice spool and the single notice sender."""

import asyncio
import json
import pymysql
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

from starlette.testclient import TestClient

from integrations.exception_http import json_acknowledgement
from mcp_server.server import build_app
from mcp_server.settings import load_settings
from dbcase import MySQLTestCase
from pricing.control_store import ControlStore
from pricing.notice_delivery import NoticeWorker
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeEvent, NoticeIngress, SaveReceipt
from pricing.operations import TaskAdmin
from pricing.service import PricingService
from pricing.store import ExecutionStore
from pricing.db.tx import tx


ROOT = Path(__file__).resolve().parents[2]


def notice(event_id="v1:life:p1:DB:OPENED:1.0", source="life"):
    body = json.dumps({"event_id": event_id}).encode()
    return NoticeEvent(event_id, "P1", source, "SYSTEM_FAULT", None, 1.0, "DB_STORAGE_ERROR", "fault", body)


class LifecycleTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.volume = self.root / "state"
        self.volume.mkdir()
        (self.volume / ".volume-id").write_text("life-volume", encoding="utf8")
        self.env = dict(
            SP_BASE_URL="https://invalid.example", SP_API_KEY="test", MCP_CLIENT_ID="client",
            MCP_ENABLED="false", WORKFLOW_ENABLED="true", MCP_READ_ENABLED="true", MCP_WRITE_ENABLED="true",
            MCP_ALLOWED_SHOPS="H4-A1", MCP_ALLOWED_MARKETPLACES="FR", **self.db_env(),
            WORKFLOW_STATE_DIR=str(self.volume), NOTICE_VOLUME_ID="life-volume", NOTICE_SOURCE_ID="life",
            EXCEPTION_CALLBACK_ENABLED="true", EXCEPTION_CALLBACK_URL="https://notice.invalid/exception",
            EXCEPTION_CALLBACK_TOKEN="notice-token", EXCEPTION_SUCCESS_CODE="0", EXCEPTION_RETRY_CODES="50001",
        )

    def app(self, **changes):
        settings = load_settings(self.env | changes)
        service = PricingService(Mock(), self.execution_store())
        return settings, build_app(settings, service)

    def test_startup_once_and_safe_stop(self):
        recovered, workers = [], []
        original = ExecutionStore.recover_on_start

        def recover(store):
            recovered.append(store.local_dir)
            return original(store)

        async def run(worker):
            workers.append(worker.source_id)

        settings, first = self.app()
        _, second = self.app()
        with patch.object(ExecutionStore, "recover_on_start", recover), patch.object(NoticeWorker, "run", run):
            with TestClient(first):
                with self.assertRaises(RuntimeError), TestClient(second):
                    self.fail("a second instance must not start")
            self.assertEqual((len(recovered), workers), (1, ["life"]))
            ControlStore(self.pool).set_paused(True, "ops")
            NoticeStore(self.pool).insert(notice())
            _, again = self.app()
            with TestClient(again):
                pass
        self.assertEqual(len(recovered), 2)
        self.assertEqual(ControlStore(self.pool).current()[0], True)
        self.assertEqual(NoticeStore(self.pool).backlog("life"), {"PENDING": 1})

    def test_lost_instance_lock_stops_workers_and_closes_database_pool(self):
        """单活实例锁丢失（连接被服务端杀掉）：关闭业务连接池，之后任何持久化都失败，不再发起新的改价。"""
        import time
        from pricing.db.errors import PoolClosed
        from pricing.db.instance_lock import lock_name

        stopped = []

        async def worker(self_):
            try:
                await asyncio.Event().wait()
            finally:
                stopped.append(True)

        settings, app = self.app()
        pool = app.state.workflow.service.store.pool
        with patch.object(NoticeWorker, "run", worker), TestClient(app):
            name = lock_name(settings.mysql.database, "serving")
            holder = self.direct("SELECT IS_USED_LOCK(%s)", (name,))[0][0]
            self.assertIsNotNone(holder)
            self.direct("KILL %s", (int(holder),))
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and not stopped:
                time.sleep(0.1)
            self.assertTrue(stopped, "后台工作者没有因失锁而停止")
            with self.assertRaises(PoolClosed):
                app.state.workflow.service.store.get("client", "any")
        self.assertTrue(pool._closed)

    def test_process_exits_after_losing_the_instance_lock(self):
        """真实进程：锁连接被服务端断开后，进程必须自己以非 0 退出码结束，才能由外部重启。"""
        import os
        import socket
        import subprocess
        import sys
        import time
        from pricing.db.instance_lock import lock_name

        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        env = {**{k: v for k, v in self.env.items() if not k.startswith("EXCEPTION_")}, "MCP_PORT": str(port)}
        process = subprocess.Popen([sys.executable, "-B", "-m", "mcp_server"], cwd=ROOT, env={**os.environ, **env},
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf8")
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.kill)
        name, holder, deadline = lock_name(env["PRICING_MYSQL_DATABASE"], "serving"), None, time.monotonic() + 30
        while holder is None and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.2)
            holder = self.direct("SELECT IS_USED_LOCK(%s)", (name,))[0][0]
        self.assertIsNotNone(holder, "服务没有启动成功")
        self.direct("KILL %s", (int(holder),))
        try:
            code = process.wait(20)
        except subprocess.TimeoutExpired:
            self.fail("失锁 20 秒后进程仍在运行")
        self.assertEqual(code, 75)

    def test_startup_requires_the_matching_schema(self):
        """只校验、不建表：版本缺失、多余或脚本被改都拒绝启动，也不执行启动恢复。"""
        from db.migrate import SchemaVersionError

        saved = self.direct("SELECT version, script, checksum, status, started_at, finished_at FROM schema_version")

        def restore():
            self.direct("DELETE FROM schema_version")
            for row in saved:
                self.direct("INSERT INTO schema_version VALUES (%s, %s, %s, %s, %s, %s)", row)

        self.addCleanup(restore)
        for change in ("DELETE FROM schema_version", "UPDATE schema_version SET checksum='changed'",
                       "UPDATE schema_version SET status='FAILED'",
                       "INSERT INTO schema_version VALUES (999, 'V999__future.sql', 'x', 'SUCCEEDED', '', '')"):
            with self.subTest(change=change), patch.object(ExecutionStore, "recover_on_start") as recover:
                restore()
                self.direct(change)
                _, app = self.app()
                with self.assertRaises(SchemaVersionError), TestClient(app):
                    pass
                recover.assert_not_called()
        restore()
        _, app = self.app()
        with TestClient(app):
            pass

    def refuse(self, reason):
        """启动必须失败且不执行启动恢复；错误里要能看出是哪个目录、什么问题。"""
        from pricing.durable import StateDirError

        _, app = self.app()
        with patch.object(ExecutionStore, "recover_on_start") as recover:
            with self.assertRaisesRegex(StateDirError, reason), TestClient(app):
                pass
        recover.assert_not_called()

    def test_state_directory_problems_refuse_startup(self):
        from pricing.fault_store import FaultStore

        marker = self.volume / ".volume-id"
        marker.write_text("another-volume", encoding="utf8")
        self.refuse("WORKFLOW_STATE_DIR.*标识")
        marker.write_text("life-volume", encoding="utf8")
        with patch("pricing.durable.DurableFiles._write", side_effect=PermissionError("read-only")):
            self.refuse("WORKFLOW_STATE_DIR.*不可写")

        FaultStore(self.volume, "life", "life-volume").append("GET", 1.0, "AUTH", {"version": 0, "opened_at": 1.0})
        journal = next(self.volume.glob("fault-*.json"))
        saved = journal.read_bytes()
        journal.write_bytes(saved + b"x")
        self.refuse("WORKFLOW_STATE_DIR.*故障日志")
        journal.write_bytes(saved)

        store = NoticeStore(self.pool)
        with patch.object(store, "insert", return_value=SaveReceipt.UNAVAILABLE):
            NoticeIngress(store, self.volume, "life-volume").save(notice())
        pending = next(self.volume.glob("*.pending"))
        saved = pending.read_bytes()
        pending.write_bytes(saved[:-1])
        self.refuse("WORKFLOW_STATE_DIR.*通知")
        self.assertEqual(pending.read_bytes(), saved[:-1], "损坏的文件要保留给人工核对")
        pending.write_bytes(saved)

        moved = self.volume.rename(self.root / "elsewhere")
        self.refuse("WORKFLOW_STATE_DIR.*不存在")
        self.assertFalse(self.volume.exists(), "正式目录缺失时不得自动新建")
        moved.rename(self.volume)
        _, app = self.app()
        with patch.object(NoticeWorker, "run", lambda worker: asyncio.sleep(0)), TestClient(app):
            pass

    def test_local_mode_creates_its_own_directory_and_warns(self):
        self.env = {k: v for k, v in self.env.items()
                    if not k.startswith("EXCEPTION_") and k not in ("WORKFLOW_STATE_DIR", "NOTICE_VOLUME_ID")}
        self.env["PRICING_LOCAL_DIR"] = str(self.root / "new" / "local")
        _, app = self.app(PRICING_LOCAL_DIR=self.env["PRICING_LOCAL_DIR"])
        with self.assertLogs("mcp_server.server", "WARNING") as logs, TestClient(app):
            pass
        self.assertIn("WORKFLOW_STATE_DIR", "".join(logs.output))

    def test_disabled_sender_still_keeps_notices(self):
        env = {k: v for k, v in self.env.items() if not k.startswith("EXCEPTION_")}
        self.env = env
        workers = []

        async def run(worker):
            workers.append(worker)

        settings, app = self.app()
        self.assertIsNone(settings.exception_callback_url)
        with patch.object(NoticeWorker, "run", run), TestClient(app):
            pass
        self.assertEqual(workers, [])

    def test_startup_reconciles_spooled_notices(self):
        settings = load_settings(self.env)
        store = NoticeStore(self.pool)
        ingress = NoticeIngress(store, self.volume, "life-volume")
        with patch.object(store, "insert", return_value=SaveReceipt.UNAVAILABLE):
            self.assertEqual(ingress.save(notice()), SaveReceipt.SPOOLED)
        self.assertEqual(store.backlog("life"), {})

        async def idle(worker):
            return None

        _, app = self.app()
        with patch.object(NoticeWorker, "run", idle), TestClient(app):
            pass
        self.assertEqual(store.backlog("life"), {"PENDING": 1})

    def test_settings_validation(self):
        for change, message in (
            ({"EXCEPTION_CALLBACK_URL": ""}, "EXCEPTION_CALLBACK_URL"),
            ({"EXCEPTION_CALLBACK_TOKEN": ""}, "EXCEPTION_CALLBACK_TOKEN"),
            ({"EXCEPTION_SUCCESS_CODE": ""}, "EXCEPTION_SUCCESS_CODE"),
            ({"EXCEPTION_SUCCESS_CODE": "ok"}, "integers"),
            ({"EXCEPTION_RETRY_CODES": "0"}, "distinct"),
            ({"EXCEPTION_CALLBACK_URL": "https://user:pw@notice.invalid/x"}, "EXCEPTION_CALLBACK_URL"),
            ({"WORKFLOW_ENABLED": "false", "MCP_ENABLED": "true", "MCP_CLIENT_TOKEN": "t"}, "WORKFLOW_ENABLED"),
        ):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, message):
                load_settings(self.env | change)
        settings = load_settings(self.env)
        self.assertEqual((settings.exception_success_code, settings.exception_retry_codes), (0, frozenset({50001})))
        self.assertEqual(settings.notice_source_id, "life")
        self.assertNotIn("notice-token", repr(settings))
        default = load_settings({k: v for k, v in self.env.items() if k != "NOTICE_SOURCE_ID"})
        self.assertEqual(default.notice_source_id, "client")

    def test_json_acknowledgement(self):
        ack = json_acknowledgement(0, frozenset({50001}))
        self.assertIs(ack(b'{"code":0,"message":"ok"}'), True)
        self.assertEqual(ack(b'{"code":50001}'), "RETRY")
        for body in (b'{"code":"0"}', b'{"code":40001}', b"[]", b"", b"not json", b'{"code":true}'):
            self.assertIs(ack(body), False)

    def test_health_reports_notices_and_fault_domains(self):
        settings = load_settings(self.env)
        service = PricingService(Mock(), self.execution_store())
        NoticeStore(self.pool).insert(notice())
        with tx(self.pool) as db:
            for seq, (domain, opened) in enumerate((("GET", 5.0), ("DB", 6.0), ("GET", None)), 1):
                body = {"domain": domain, "state": {"opened_at": opened}, "at": seq}
                db.execute("INSERT INTO fault_facts (source, seq, body) VALUES (%s,%s,%s)", ("life", seq, json.dumps(body)))
        health = TaskAdmin(service, settings.access, notice_source="life").health()
        self.assertEqual(health["notice_backlog"], {"PENDING": 1})
        self.assertEqual(health["fault_domains"], {"GET": "CLOSED", "DB": "OPEN"})
        self.assertNotIn("notice-token", json.dumps(health))
