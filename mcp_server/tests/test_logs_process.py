"""运行日志（#24）的真实进程验证：真实服务进程 + 随机 MySQL 测试库 + 本机模拟的刊登和回传接口，不会真实改价。"""
import os
import re
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

from dbcase import MySQLTestCase

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "e2e"))

from catalog import Item  # noqa: E402
from simulators import API_KEY, RESULT_TOKEN, Simulator, World  # noqa: E402
from pricing.workflow_store import PricingTask, WorkflowStore  # noqa: E402

_TOKEN = "process-client-token"
_LINE = re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\+08:00 (INFO|WARNING|ERROR|CRITICAL) +[\w.]+ .+")


class ServiceLogTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        items = [Item("mcp", "MCP-SKU", marketplace="GB"), Item("ok", "OK SKU"),
                 Item("issue", "ISSUE-SKU", behavior="issue"), Item("same", "SAME-SKU", price="42.99")]
        self.world = World(items, get_delay=0.02, post_delay=0.02, effect_delay=0.2)
        simulator = Simulator(self.world)
        self.addCleanup(simulator.close)
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            self.port = free.getsockname()[1]
        self.log_dir, self.terminal = self.local_dir / "logs", self.local_dir / "terminal.txt"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(
            ("SP_", "MCP_", "PRICING_", "WORKFLOW_", "KAFKA_", "NOTICE_", "RESULT_", "EXCEPTION_", "MONITORING_", "LOG_"))}
        self.env |= dict(
            self.db_env(), SP_BASE_URL=simulator.url, SP_API_KEY=API_KEY, LOG_LEVEL="INFO", LOG_DIR=str(self.log_dir),
            MCP_ENABLED="true", MCP_BIND_HOST="127.0.0.1", MCP_PORT=str(self.port), MCP_CLIENT_ID="client",
            MCP_CLIENT_TOKEN=_TOKEN, MCP_READ_ENABLED="true", MCP_WRITE_ENABLED="true",
            MCP_ALLOWED_HOSTS=f"127.0.0.1:{self.port}", MCP_ALLOWED_ORIGINS=f"http://127.0.0.1:{self.port}",
            MCP_ALLOWED_SHOPS="H4-A1", MCP_ALLOWED_MARKETPLACES="DE,GB", WORKFLOW_ENABLED="true",
            VERIFY_DELAYS="1,1,1", PYTHONIOENCODING="utf-8", KAFKA_ENABLED="false", EXCEPTION_CALLBACK_ENABLED="false",
            RESULT_CALLBACK_ENABLED="true", RESULT_CALLBACK_URL=simulator.url + "/api/amazon/price/result",
            RESULT_CALLBACK_TOKEN=RESULT_TOKEN, RESULT_SUCCESS_CODE="0", RESULT_RETRY_CODES="50001",
        )
        self.http = self.enterContext(requests.Session())
        self.http.trust_env = False

    # ---- 服务进程 ----
    def start(self):
        with self.terminal.open("ab") as out:
            process = subprocess.Popen(
                [sys.executable, "-B", "-m", "mcp_server"], cwd=ROOT, env=self.env, stdout=out, stderr=out,
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        self.until(lambda: process.poll() is not None or self.reachable(), "服务没有启动")
        self.assertIsNone(process.poll(), self.output())
        return process

    def stop(self, process):
        process.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
        process.wait(20)

    def reachable(self):
        with socket.socket() as probe:
            probe.settimeout(0.5)
            return probe.connect_ex(("127.0.0.1", self.port)) == 0

    def until(self, ready, message, seconds=30):
        deadline = time.monotonic() + seconds
        while not ready():
            self.assertLess(time.monotonic(), deadline, message)
            time.sleep(0.1)

    def output(self):
        return self.terminal.read_text(encoding="utf-8", errors="replace")

    def lines(self):
        return (self.log_dir / "service.log").read_text(encoding="utf-8").splitlines()

    # ---- 请求 ----
    def post(self, body, token=_TOKEN, query=""):
        return self.http.post(f"http://127.0.0.1:{self.port}/mcp{query}", json=body, timeout=15, headers={
            "Authorization": f"Bearer {token}", "Accept": "application/json, text/event-stream"})

    def call(self, tool, **args):
        reply = self.post({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": {"name": tool, "arguments": {"shop": "H4-A1", "marketplace": "GB"} | args}})
        return reply.json()["result"]["structuredContent"]

    def update(self, request_id, **changes):
        return self.call("update_amazon_listing_price", **{
            "seller_sku": "MCP-SKU", "request_id": request_id, "approval_id": "APR-" + request_id,
            "operator_id": "OP-1", "new_price": "42.99", "dry_run": False} | changes)

    def enqueue(self, request_id, sku):
        task = PricingTask(request_id=request_id, shop="H4-A1", seller_sku=sku, marketplace="DE",
                           approval_id="APR-" + request_id, operator_id="OP-1", new_price="42.99")
        WorkflowStore(self.pool).enqueue("client", task, time.time())

    def delivered(self, count):
        done = "SELECT COUNT(*) FROM pricing_tasks WHERE delivery_status='DELIVERED'"
        self.until(lambda: self.direct(done)[0][0] == count, "异步任务没有完成")

    def test_calls_tasks_and_secrets(self):
        service = self.start()
        results = [
            self.call("get_amazon_listing_price", seller_sku="MCP-SKU"),
            self.update("MCP-1", dry_run=True),
            self.update("MCP-1"),
            self.update("MCP-2"),                                # 同商品上一条已生效
            self.update("MCP-1", new_price="41.99"),             # 编号冲突
            self.update("MCP-3", shop="H1-A1"),                  # 店铺未授权
            self.update("MCP-4", seller_sku="A\nB", extra=1),    # 参数错误
        ]
        self.delivered(2)
        results.append(self.call("get_amazon_listing_price", seller_sku="MCP-SKU", request_id="MCP-1"))
        self.assertEqual([r["code"] for r in results], [
            "PRICE_QUERY_SUCCESS", "PRICE_UPDATE_VALIDATED", "PRICE_UPDATE_CONFIRMED", "PRICE_ALREADY_AT_TARGET",
            "REQUEST_ID_CONFLICT", results[5]["code"], "INVALID_ARGUMENT", "PRICE_UPDATE_CONFIRMED"])
        self.assertFalse(results[5]["ok"])
        self.assertEqual(self.post({}, token="WRONG-TOKEN-VALUE", query="?token=QUERY-SECRET-VALUE").status_code, 401)

        for request_id, sku in (("TASK-OK", "OK SKU"), ("TASK-ISSUE", "ISSUE-SKU"), ("TASK-SAME", "SAME-SKU")):
            self.enqueue(request_id, sku)
        self.delivered(5)
        self.until(lambda: sum(" pricing.delivery " in line for line in self.lines()) == 5, "缺少回传日志")
        self.stop(service)

        lines = self.lines()
        for line in lines:
            self.assertRegex(line, _LINE)
        self.assertEqual(self.output().splitlines(), lines)  # 终端与文件内容一致

        calls = [line for line in lines if " mcp.call " in line]
        self.assertEqual([re.search(r" code=(\w+)", line)[1] for line in calls], [r["code"] for r in results])
        saved = dict(self.direct("SELECT request_id, JSON_UNQUOTE(JSON_EXTRACT(outcome, '$.status')) FROM pricing_tasks"))
        self.assertEqual(saved, {"MCP-1": "CONFIRMED", "MCP-2": "NO_CHANGE", "TASK-OK": "CONFIRMED",
                                 "TASK-ISSUE": "REJECTED", "TASK-SAME": "NO_CHANGE"})
        for request_id, status in saved.items():
            own = [line for line in lines if f"request_id={request_id} " in line and " mcp.call " not in line]
            self.assertEqual(len(own), 2, own)
            self.assertIn(f" status={status} ", next(line for line in own if " pricing.outcome " in line))
            self.assertIn(" status=DELIVERED attempts=1", next(line for line in own if " pricing.delivery " in line))

        rejected = next(line for line in lines if " pricing.outcome request_id=TASK-ISSUE " in line)
        self.assertTrue(rejected.endswith(" issues=90220"), rejected)  # 平台给出的拒绝错误码

        text = "\n".join(lines) + self.output()
        for secret in (API_KEY, _TOKEN, RESULT_TOKEN, "WRONG-TOKEN-VALUE", "QUERY-SECRET-VALUE"):
            self.assertNotIn(secret, text)
        self.assertIsNone(re.search(rf"(?<![\w.-]){re.escape(self._cfg.password)}(?![\w.-])", text))

        self.stop(self.start())
        self.assertEqual(self.lines()[:len(lines)], lines)  # 重启后继续追加
        self.assertGreater(len(self.lines()), len(lines))

    def test_waiting_request_is_answered_before_a_normal_stop(self):
        self.world.effect_delay = 60  # 停止前一直读不到目标价
        self.env["REPLY_TIMEOUT_SECONDS"] = "4"
        service = self.start()
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(self.update, "MCP-1")
            self.until(lambda: self.world.posts, "没有提交改价")
            self.stop(service)
            result = pending.result(10)
        self.assertEqual((result["ok"], result["code"]), (False, "PRICE_VERIFICATION_TIMEOUT"))
        self.assertEqual(len(self.world.posts), 1)

    def test_unusable_log_directory_does_not_stop_pricing(self):
        self.log_dir.write_text("occupied by a file", encoding="utf-8")
        service = self.start()
        self.assertEqual(self.update("MCP-1")["code"], "PRICE_UPDATE_CONFIRMED")
        self.delivered(1)
        self.assertEqual(self.call("get_amazon_listing_price", seller_sku="MCP-SKU", request_id="MCP-1")["code"],
                         "PRICE_UPDATE_CONFIRMED")
        self.stop(service)
        self.assertEqual(len(self.world.posts), 1)
        output = self.output()
        self.assertIn("LOG_DIR 不可用", output)
        self.assertEqual(output.count(" mcp.call "), 2)
        self.assertEqual(self.log_dir.read_text(encoding="utf-8"), "occupied by a file")
