import json
import unittest
from unittest.mock import Mock

from starlette.testclient import TestClient

from dbcase import MySQLTestCase
from mcp_server.server import build_app
from mcp_server.settings import load_settings
from pricing.service import PricingService
from pricing.db.instance_lock import InstanceLock, LockNotAcquired
from pricing.db.pool import make_pool
from test_update import quote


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
        self.assertEqual((policy.verification_delays, policy.verification_timeout), ((5, 5, 10, 60), 900))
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

    def test_mcp_exchange_confirms_one_update(self):
        started = self.send("initialize", {
            "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "tests", "version": "1"},
        })
        self.assertEqual(started.status_code, 200)
        self.assertEqual(self.send("notifications/initialized").status_code, 202)
        advertised = self.send("tools/list").json()["result"]["tools"]
        self.assertEqual({tool["name"] for tool in advertised},
                         {"get_amazon_listing_price", "update_amazon_listing_price"})
        self.http.get_item.side_effect = [quote("49.99"), quote("49.99"), quote("42.99")]
        self.http.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
        query = self.call("get_amazon_listing_price", _TARGET)
        self.assertEqual(query["data"]["current_price"], "49.99")
        args = _TARGET | {"request_id": "r", "approval_id": "a", "operator_id": "o",
                          "new_price": "42.99", "dry_run": False}
        submitted = self.call("update_amazon_listing_price", args)
        self.assertEqual(submitted["data"]["execution_status"], "SUBMITTED")
        self.assertEqual(self.call("update_amazon_listing_price", args), submitted)
        confirmed = self.call("get_amazon_listing_price", _TARGET | {"request_id": "r"})
        self.assertEqual(confirmed["data"]["execution_status"], "CONFIRMED")
        self.http.modify_price.assert_called_once()

    def test_same_database_cannot_have_two_serving_processes(self):
        # TestClient 已进入应用生命周期并持有实例锁；第二个实例必须被拒绝，不能恢复在途占用。
        with self.assertRaises(LockNotAcquired):
            InstanceLock(self.settings.mysql, "serving").acquire()
