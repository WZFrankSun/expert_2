import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import anyio
from starlette.testclient import TestClient

from dbcase import MySQLTestCase
from mcp_server.server import build_app
from mcp_server.settings import load_settings
from mcp_server.tools import call_pricing_tool
from pricing.service import PricingService
from pricing.db.errors import CommitUncertain, DatabaseUnavailable
from pricing.db.instance_lock import InstanceLock, LockNotAcquired
from pricing.db.pool import make_pool
from pricing.workflow import PricingWorkflow
from test_update import quote
from test_workflow import WorkflowCase


_HEADERS = {"Authorization": "Bearer fixture-token", "Accept": "application/json, text/event-stream"}
_TARGET = {"shop": "H4-A1", "seller_sku": "DEMO-SKU", "marketplace": "FR"}


def rpc(method, params=None, request_id=1):
    message = {"jsonrpc": "2.0", "method": method}
    if method != "notifications/initialized":
        message["id"] = request_id
    if params is not None:
        message["params"] = params
    return message


class ListenerSettingsTests(unittest.TestCase):
    def setUp(self):
        self.environ = {
            "SP_BASE_URL": "https://upstream.invalid",
            "SP_API_KEY": "fixture-only",
            "MCP_CLIENT_ID": "monitor-platform",
            "MCP_CLIENT_TOKEN": "fixture-token",
            # 仅用于配置解析；加载设置不会建立数据库连接。
            "PRICING_MYSQL_HOST": "db.invalid", "PRICING_MYSQL_USER": "svc",
            "PRICING_MYSQL_PASSWORD": "fixture-secret", "PRICING_MYSQL_DATABASE": "pricing",
        }

    def test_mysql_settings_are_required_and_secret_is_not_exposed(self):
        settings = load_settings(self.environ)
        self.assertEqual((settings.mysql.host, settings.mysql.port, settings.mysql.database), ("db.invalid", 3306, "pricing"))
        self.assertNotIn("fixture-secret", repr(settings))
        self.assertNotIn("fixture-secret", repr(settings.mysql))
        for key in ("PRICING_MYSQL_HOST", "PRICING_MYSQL_USER", "PRICING_MYSQL_PASSWORD", "PRICING_MYSQL_DATABASE"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                load_settings({k: v for k, v in self.environ.items() if k != key})
        for key, value in (("PRICING_MYSQL_PORT", "0"), ("PRICING_MYSQL_PORT", "abc"), ("PRICING_MYSQL_POOL_SIZE", "0")):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                load_settings(self.environ | {key: value})

    def test_default_listener_matches_local_workbuddy_port(self):
        settings = load_settings(self.environ)
        self.assertEqual((settings.bind_host, settings.port), ("127.0.0.1", 8012))
        self.assertIn("127.0.0.1:8012", settings.allowed_hosts)
        self.assertIn("http://127.0.0.1:8012", settings.allowed_origins)

    def test_optional_worker_flags_and_policy(self):
        default = load_settings(self.environ)
        self.assertIsNone(default.kafka)
        self.assertIsNone(default.monitoring_token)
        self.assertTrue(default.mcp_enabled)
        self.assertIsNone(default.workflow_policy)
        env = self.environ | {
            "MCP_ENABLED": "false", "WORKFLOW_ENABLED": "true", "MCP_READ_ENABLED": "true",
            "MCP_WRITE_ENABLED": "true", "MCP_ALLOWED_SHOPS": "H4-A1", "MCP_ALLOWED_MARKETPLACES": "FR",
            "PRECHECK_RETRY_DELAYS": "1, 4", "VERIFY_DELAYS": "1,2",
            "VERIFY_TIMEOUT_SECONDS": "25", "RESULT_RETRY_DELAYS": "0.5",
        }
        del env["MCP_CLIENT_TOKEN"]
        settings = load_settings(env)
        self.assertIsNone(settings.callback_url)
        policy = settings.workflow_policy
        self.assertEqual(policy.submission_retry_delays, (1, 4))
        self.assertEqual(policy.verification_delays, (1, 2))
        self.assertEqual(policy.verification_timeout, 25)
        self.assertEqual(policy.delivery_retry_delays, (0.5,))
        for key, value in (
            ("KAFKA_ENABLED", "true"), ("MCP_READ_ENABLED", "false"), ("RESULT_CALLBACK_ENABLED", "true"),
            ("VERIFY_TIMEOUT_SECONDS", "nan"), ("VERIFY_DELAYS", "5,0"), ("VERIFY_DELAYS", "1,,2"),
            ("RESULT_RETRY_DELAYS", "-1"), ("WORKFLOW_ENABLED", "false"),
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                load_settings(env | {key: value})
        with self.assertRaises(ValueError):
            load_settings(self.environ | {"RESULT_CALLBACK_ENABLED": "true"})

    def test_retired_attempt_limit_is_rejected_with_instructions(self):
        env = self.environ | {"WORKFLOW_ENABLED": "true", "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true",
                              "MCP_ALLOWED_SHOPS": "H4-A1", "MCP_ALLOWED_MARKETPLACES": "FR"}
        policy = load_settings(env).workflow_policy
        self.assertEqual((policy.verification_delays, policy.verification_timeout), ((5, 5, 10, 10, 10, 60), 900))
        for value in ("3", ""):
            with self.subTest(value=value), self.assertRaisesRegex(
                    ValueError, "VERIFY_MAX_ATTEMPTS.*VERIFY_DELAYS.*VERIFY_TIMEOUT_SECONDS"):
                load_settings(env | {"VERIFY_MAX_ATTEMPTS": value})

    def test_submission_rate_cannot_exceed_the_listing_platform_limit(self):
        for value in (1, 2):
            self.assertEqual(load_settings(self.environ | {"SP_POST_RPS": str(value)}).sp_post_rps, value)
        with self.assertRaisesRegex(ValueError, "SP_POST_RPS 不得大于 2"):
            load_settings(self.environ | {"SP_POST_RPS": "3"})

    def test_environment_can_override_bind_address_and_port(self):
        settings = load_settings(self.environ | {"MCP_BIND_HOST": "::1", "MCP_PORT": "8020"})
        self.assertEqual((settings.bind_host, settings.port), ("::1", 8020))
        self.assertIn("[::1]:8020", settings.allowed_hosts)
        self.assertIn("http://localhost:8020", settings.allowed_origins)


class AcceptTests(WorkflowCase):
    """正式改价经 /mcp 只写入后台任务；后台循环在用例中手动推进。"""

    def setUp(self):
        super().setUp()
        settings = load_settings({
            "SP_BASE_URL": "https://upstream.invalid", "SP_API_KEY": "fixture-only", **self.db_env(),
            "MCP_CLIENT_ID": self.access.client_id, "MCP_CLIENT_TOKEN": "fixture-token",
            "MCP_ALLOWED_HOSTS": "testserver", "MCP_ALLOWED_ORIGINS": "http://testserver",
            "MCP_ALLOWED_SHOPS": "H4-A1", "MCP_ALLOWED_MARKETPLACES": "FR",
            "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true",
        })
        self.enterContext(patch.object(self.workflow, "run", anyio.sleep_forever))
        self.client = self.enterContext(TestClient(build_app(settings, workflow=self.workflow)))

    def arguments(self, **changes):
        return _TARGET | {"request_id": "req-1", "approval_id": "a", "operator_id": "o", "new_price": "42.99"} | changes

    def post(self, tool="update_amazon_listing_price", **changes):
        arguments = self.arguments(**changes) if tool.startswith("update") else _TARGET | changes
        reply = self.client.post("/mcp", headers=_HEADERS, json=rpc("tools/call", {"name": tool, "arguments": arguments}))
        self.assertEqual(reply.status_code, 200)
        return reply.json()

    def call(self, **changes):
        return self.post(**changes)["result"]

    def query(self, **changes):
        return self.post("get_amazon_listing_price", **changes)["result"]

    def drain(self):
        """推进后台直到任务全部回传；提交后读到目标价。"""
        accept = self.upstream.modify_price.return_value

        def effective(*_):
            self.upstream.get_item.return_value = quote("42.99")
            return accept

        self.upstream.modify_price.side_effect = effective
        for _ in range(8):
            self.workflow.run_once()
            self.now += 2

    def tasks(self):
        return self.direct("SELECT COUNT(*) FROM pricing_tasks")[0][0]

    def test_live_update_is_stored_and_not_submitted_in_the_call(self):
        result = self.call(dry_run=False)
        self.assertFalse(result["isError"])
        self.assertEqual(result["structuredContent"], {
            "ok": True, "code": "OK", "message": "OK", "retryable": False, "data": {"request_id": "req-1"}})
        self.assertEqual(json.loads(result["content"][0]["text"]), result["structuredContent"])
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()
        self.assertIsNotNone(self.workflow.get("req-1"))

    def test_resend_is_idempotent_and_conflict_is_rejected(self):
        with ThreadPoolExecutor(4) as pool:
            replies = list(pool.map(lambda _: self.call(dry_run=False), range(4)))
        self.assertEqual({reply["isError"] for reply in replies}, {False})
        self.assertEqual(self.tasks(), 1)
        conflict = self.call(dry_run=False, new_price="39.99")
        self.assertEqual((conflict["isError"], conflict["structuredContent"]["code"]), (True, "REQUEST_ID_CONFLICT"))
        self.drain()
        self.assertFalse(self.call(dry_run=False)["isError"])  # 完成后重发仍按已接收处理，不再改价
        self.drain()
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()

    def test_live_update_requires_workflow_and_callback(self):
        silent = PricingWorkflow(self.pricing, self.access, None, policy=self.policy, clock=lambda: self.now)
        for workflow in (None, silent):
            reply = call_pricing_tool(self.pricing, self.access, "update_amazon_listing_price",
                                      self.arguments(dry_run=False), workflow)
            self.assertEqual((reply.isError, reply.structuredContent["code"]), (True, "SERVICE_NOT_READY"))
        self.assertEqual(self.tasks(), 0)
        self.upstream.get_item.assert_not_called()

    def test_dry_run_still_answers_immediately(self):
        result = self.call()["structuredContent"]
        self.assertEqual(result["code"], "PRICE_UPDATE_VALIDATED")
        self.assertIsNone(self.workflow.get("req-1"))
        self.upstream.modify_price.assert_not_called()

    def test_query_reports_only_the_saved_conclusion(self):
        self.call(dry_run=False)
        for _ in range(2):
            pending = self.query(request_id="req-1")
            self.assertFalse(pending["isError"])
            self.assertEqual(pending["structuredContent"], {
                "ok": True, "code": "RESULT_NOT_READY", "message": "尚无最终结论", "retryable": False,
                "data": {"request_id": "req-1"}})
            self.upstream.get_item.assert_not_called()
            self.workflow.run_once()  # 第二次查询时已提交、等待回查，同样不返回中间状态
            self.upstream.get_item.reset_mock()
        self.upstream.modify_price.assert_called_once()
        self.upstream.get_item.return_value = quote("42.99")
        self.drain()
        self.upstream.get_item.reset_mock()
        done = self.query(request_id="req-1")["structuredContent"]
        self.assertEqual((done["ok"], done["code"]), (True, "PRICE_UPDATE_CONFIRMED"))
        self.assertEqual(done["data"], self.receiver.post.call_args.kwargs["json"])
        self.assertEqual(done["data"]["status"], "SUCCESS")
        self.upstream.get_item.assert_not_called()

    def test_query_of_a_failed_task_is_a_successful_call(self):
        self.upstream.modify_price.return_value = {"status": "INVALID"}
        self.call(dry_run=False)
        for _ in range(3):
            self.workflow.run_once()
        result = self.query(request_id="req-1")
        self.assertFalse(result["isError"])
        self.assertEqual((result["structuredContent"]["code"], result["structuredContent"]["data"]["status"]),
                         ("PRICE_UPDATE_REJECTED", "FAILED"))

    def test_query_must_match_the_original_target_and_permissions(self):
        self.call(dry_run=False)
        for changes, code in (({"seller_sku": "other"}, "REQUEST_ID_CONFLICT"), ({"marketplace": "DE"}, "FORBIDDEN"),
                              ({"shop": "H1-A1"}, "FORBIDDEN")):
            with self.subTest(changes=changes):
                result = self.query(**{"request_id": "req-1"} | changes)
                self.assertEqual((result["isError"], result["structuredContent"]["code"]), (True, code))
        self.assertEqual(self.query(request_id="unknown")["structuredContent"]["code"], "REQUEST_NOT_FOUND")
        self.upstream.get_item.assert_not_called()

    def test_legacy_direct_submission_can_still_be_checked(self):
        self.pricing.update_price(self.access, **self.arguments(dry_run=False))
        self.upstream.get_item.return_value = quote("42.99")
        result = self.query(request_id="req-1")["structuredContent"]
        self.assertEqual((result["code"], result["data"]["execution_status"]), ("PRICE_UPDATE_CONFIRMED", "CONFIRMED"))

    def test_uncertain_storage_returns_protocol_error_then_resend_works(self):
        for error in (CommitUncertain("secret-host"), DatabaseUnavailable("secret-host"), RuntimeError("secret-host")):
            with self.subTest(error=type(error).__name__), \
                    patch.object(self.workflow.store, "enqueue", side_effect=error):
                body = self.post(dry_run=False)
                self.assertNotIn("result", body)
                self.assertEqual(body["error"]["code"], -32603)
                self.assertIn("原请求编号", body["error"]["message"])
                self.assertNotIn("secret-host", json.dumps(body))
        self.assertFalse(self.call(dry_run=False)["isError"])
        self.assertEqual(self.tasks(), 1)

    def test_committed_but_unconfirmed_task_is_not_duplicated(self):
        """任务其实已写入，只是没有收到数据库确认：先返回协议错误，重发后仍只有一个任务。"""
        enqueue = self.workflow.store.enqueue

        def lost_reply(*args):
            enqueue(*args)
            raise CommitUncertain("lost")

        with patch.object(self.workflow.store, "enqueue", side_effect=lost_reply):
            self.assertIn("error", self.post(dry_run=False))
        self.assertEqual(self.call(dry_run=False)["structuredContent"]["code"], "OK")
        self.drain()
        self.assertEqual(self.tasks(), 1)
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()

    def test_rejected_requests_are_not_stored(self):
        for changes, code in (({"shop": "H1-A1"}, "FORBIDDEN"), ({"marketplace": "DE"}, "FORBIDDEN"),
                              ({"shop": "unknown"}, "UNSUPPORTED_SHOP"), ({"approval_id": " "}, "APPROVAL_REQUIRED"),
                              ({"approval_id": "a" * 129}, "INVALID_ARGUMENT"), ({"new_price": "4,2"}, "INVALID_ARGUMENT"),
                              ({"new_price": "0"}, "INVALID_ARGUMENT"), ({"request_id": " "}, "INVALID_ARGUMENT"),
                              ({"seller_sku": "s" * 256}, "INVALID_ARGUMENT"),
                              ({"expected_current_price": "0"}, "INVALID_ARGUMENT")):
            with self.subTest(changes=changes):
                result = self.call(dry_run=False, **changes)
                self.assertEqual((result["isError"], result["structuredContent"]["code"]), (True, code))
        self.assertEqual(self.tasks(), 0)
        self.upstream.get_item.assert_not_called()


class McpTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.settings = load_settings({
            "SP_BASE_URL": "https://upstream.invalid",
            "SP_API_KEY": "fixture-only",
            "MCP_CLIENT_ID": "monitor-platform",
            "MCP_CLIENT_TOKEN": "fixture-token",
            **self.db_env(),
            "MCP_ALLOWED_HOSTS": "testserver",
            "MCP_ALLOWED_ORIGINS": "http://testserver",
            "MCP_ALLOWED_SHOPS": "H4-A1",
            "MCP_ALLOWED_MARKETPLACES": "FR,UK",
            "MCP_READ_ENABLED": "true",
            "MCP_WRITE_ENABLED": "true",
        })
        self.http = Mock()
        self.store = self.execution_store(make_pool(self.settings.mysql, 4))
        self.addCleanup(self.store.pool.close)
        self.app = build_app(self.settings, PricingService(self.http, self.store))
        self.client = self.enterContext(TestClient(self.app))

    def send(self, method, params=None, **extra_headers):
        return self.client.post("/mcp", headers=_HEADERS | extra_headers, json=rpc(method, params))

    def call(self, tool, args):
        response = self.send("tools/call", {"name": tool, "arguments": args})
        self.assertEqual(response.status_code, 200)
        result = response.json()["result"]
        data = result["structuredContent"]
        self.assertEqual(json.loads(result["content"][0]["text"]), data)
        return data

    def test_auth_and_origin_reject_before_upstream_call(self):
        message = rpc("tools/list")
        unauthorized = self.client.post("/mcp", json=message)
        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(self.send("tools/list", Origin="https://elsewhere.invalid").status_code, 403)
        self.assertGreaterEqual(self.send("tools/list", Host="elsewhere.invalid").status_code, 400)
        self.http.get_item.assert_not_called()
        self.http.modify_price.assert_not_called()

    def test_protocol_handshake_and_live_query(self):
        started = self.send("initialize", {
            "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "tests", "version": "1"},
        })
        self.assertEqual(started.status_code, 200)
        self.assertEqual(self.send("notifications/initialized").status_code, 202)
        advertised = self.send("tools/list").json()["result"]["tools"]
        self.assertEqual({tool["name"] for tool in advertised},
                         {"get_amazon_listing_price", "update_amazon_listing_price"})
        self.http.get_item.return_value = quote("49.99")
        query = self.call("get_amazon_listing_price", _TARGET)
        self.assertEqual(query["data"]["current_price"], "49.99")

    def test_live_update_without_workflow_is_refused(self):
        args = _TARGET | {"request_id": "r", "approval_id": "a", "operator_id": "o",
                          "new_price": "42.99", "dry_run": False}
        self.assertEqual(self.call("update_amazon_listing_price", args)["code"], "SERVICE_NOT_READY")
        self.http.modify_price.assert_not_called()

    def test_same_database_cannot_have_two_serving_processes(self):
        # TestClient 已进入应用生命周期并持有实例锁；第二个实例必须被拒绝，不能恢复在途占用。
        with self.assertRaises(LockNotAcquired):
            InstanceLock(self.settings.mysql, "serving").acquire()
