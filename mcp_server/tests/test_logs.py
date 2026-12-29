"""运行日志（#24）：落盘、轮转、降级，以及 MCP 调用日志。均不需要数据库。"""
import io
import logging
import re
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from dbcase import call_pricing_tool
from mcp_server import logs
from mcp_server.settings import load_settings
from pricing.log_fields import kv
from pricing.service import ClientAccess, PricingService, tool_result
from pricing.workflow import PricingWorkflow
from pricing.workflow_store import TaskState

_LINE = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\+08:00 (DEBUG|INFO|WARNING|ERROR|CRITICAL) +[\w.]+ .+$")
_QUERY, _UPDATE = "get_amazon_listing_price", "update_amazon_listing_price"


class LogCase(unittest.TestCase):
    """每个用例使用独立目录，结束后还原全局日志配置。"""

    def setUp(self):
        root = logging.getLogger()
        names = (*logs.PROJECT_LOGGERS, "uvicorn", "uvicorn.access")
        saved = root.handlers[:], root.level, {n: logging.getLogger(n).level for n in names}
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory())) / "logs"
        self.terminal = io.StringIO()
        self.enterContext(redirect_stderr(self.terminal))

        def restore():
            for handler in root.handlers[:]:
                root.removeHandler(handler)
                if handler not in saved[0]:
                    handler.close()
            for handler in saved[0]:
                root.addHandler(handler)
            root.setLevel(saved[1])
            for name, level in saved[2].items():
                logging.getLogger(name).setLevel(level)
            logging.getLogger("uvicorn.access").filters.clear()

        self.addCleanup(restore)

    def lines(self):
        return (self.dir / "service.log").read_text(encoding="utf-8").splitlines()


class FileTests(LogCase):
    def test_same_plain_text_on_terminal_and_file_in_beijing_time(self):
        logs.configure("INFO", self.dir)
        record = logging.LogRecord("mq.health", logging.INFO, "", 0, "kafka_recovered source=%s", ("s",), None)
        record.created = 0
        logging.getLogger("mq.health").handle(record)
        self.assertEqual(self.lines()[-1], "1970-01-01 08:00:00+08:00 INFO    mq.health kafka_recovered source=s")
        self.assertEqual(self.terminal.getvalue().splitlines(), self.lines())
        for line in self.lines():
            self.assertRegex(line, _LINE)

    def test_restart_appends(self):
        for text in ("first", "second"):
            logs.configure("INFO", self.dir)
            logging.getLogger("pricing").info(text)
        self.assertEqual([line.rsplit(" ", 1)[1] for line in self.lines()], ["first", "second"])

    def test_only_project_and_uvicorn_loggers_emit_info(self):
        logs.configure("INFO", self.dir)
        for name in ("pricing.outcome", "mcp.call", "mcp_server.server", "mq.ingress", "uvicorn.error"):
            logging.getLogger(name).info("visible-%s", name)
        for name in ("mcp.server.lowlevel", "aiokafka", "urllib3.connectionpool"):
            logging.getLogger(name).info("hidden-%s", name)
        text = "\n".join(self.lines())
        self.assertEqual(text.count("visible-"), 5)
        self.assertNotIn("hidden-", text)

    def test_level_applies_to_project_loggers(self):
        logs.configure("ERROR", self.dir)
        logging.getLogger("pricing").warning("quiet")
        logging.getLogger("pricing").error("loud")
        self.assertEqual(len(self.lines()), 1)

    def test_control_characters_and_tracebacks_stay_on_one_line(self):
        logs.configure("INFO", self.dir)
        logging.getLogger("pricing").warning("a\nb\r\x1b[31m\u2028\ud800 中文")
        try:
            raise ValueError("line1\nline2")
        except ValueError:
            logging.getLogger("uvicorn.error").exception("startup failed")
        self.assertEqual(len(self.lines()), 2)
        self.assertTrue(self.lines()[0].endswith(r"a\nb\r\x1b[31m\u2028\ud800 中文"))
        self.assertIn(r"ValueError: line1\nline2", self.lines()[1])

    def test_access_log_drops_query_string(self):
        logs.configure("INFO", self.dir)
        logging.getLogger("uvicorn.access").info(
            '%s - "%s %s HTTP/%s" %d', "127.0.0.1:1", "GET", "/mcp?token=secret", "1.1", 401)
        self.assertIn('"GET /mcp HTTP/1.1" 401', self.lines()[-1])
        self.assertNotIn("secret", self.lines()[-1] + self.terminal.getvalue())

    def test_rotation_keeps_ten_files(self):
        self.assertEqual((logs.MAX_BYTES, logs.BACKUPS), (20 * 1024 * 1024, 10))
        with patch.object(logs, "MAX_BYTES", 200):
            logs.configure("INFO", self.dir)
            (self.dir / "service-notes.log").write_text("mine", encoding="utf-8")
            for i in range(60):
                logging.getLogger("pricing").info("row=%03d %s", i, "x" * 80)
        history = sorted(p for p in self.dir.iterdir() if re.fullmatch(r"service-\d{8}-\d{6}-\d{6}\.log", p.name))
        self.assertEqual(len(history), 10)
        rows = [int(n) for p in (*history, self.dir / "service.log")
                for n in re.findall(r"row=(\d+)", p.read_text(encoding="utf-8"))]
        self.assertEqual(rows, list(range(rows[0], 60)))  # 保留的是最近的连续记录
        self.assertEqual((self.dir / "service-notes.log").read_text(encoding="utf-8"), "mine")


class DegradedTests(LogCase):
    """日志写不进去时，业务照常运行，终端有告警。"""

    def test_unusable_directory_falls_back_to_terminal(self):
        self.dir.write_text("occupied by a file", encoding="utf-8")
        logs.configure("INFO", self.dir)
        logging.getLogger("pricing").info("still here")
        output = self.terminal.getvalue()
        self.assertIn("LOG_DIR", output)
        self.assertIn("WARNING", output)
        self.assertIn("still here", output)

    def test_write_failure_alerts_once_and_recovers(self):
        logs.configure("INFO", self.dir)
        handler = next(h for h in logging.getLogger().handlers if isinstance(h, logs.LogFile))
        stream = Mock(wraps=handler.stream)
        stream.write.side_effect = OSError(28, "No space left on device")
        with patch.object(handler, "stream", stream):
            for i in range(5):
                logging.getLogger("pricing").info("lost-%d", i)
        logging.getLogger("pricing").info("recovered")
        output = self.terminal.getvalue()
        self.assertEqual(output.count("日志文件写入失败"), 1)
        self.assertNotIn("Traceback", output)
        self.assertEqual(sum(f"lost-{i}" in output for i in range(5)), 5)
        self.assertEqual(len(self.lines()), 1)

    def test_blocked_rotation_keeps_history_and_keeps_writing(self):
        with patch.object(logs, "MAX_BYTES", 200):
            logs.configure("INFO", self.dir)
            for i in range(8):
                logging.getLogger("pricing").info("row=%d %s", i, "x" * 80)
            before = {p.name for p in self.dir.iterdir()}
            with patch("mcp_server.logs.os.rename", side_effect=PermissionError(13, "in use")) as rename:
                for i in range(8, 20):
                    logging.getLogger("pricing").info("row=%d %s", i, "x" * 80)
            rename.assert_called_once()  # 失败后隔一段时间再试，不逐条重试
        self.assertEqual({p.name for p in self.dir.iterdir()}, before)
        self.assertIn("row=19", self.lines()[-1])
        self.assertEqual(self.terminal.getvalue().count("日志文件轮转失败"), 1)

    @unittest.skipUnless(sys.platform == "win32", "Windows 不允许重命名被其他程序打开的文件")
    def test_file_opened_by_another_program(self):
        with patch.object(logs, "MAX_BYTES", 200):
            logs.configure("INFO", self.dir)
            logging.getLogger("pricing").info("row=0 %s", "x" * 150)
            with (self.dir / "service.log").open(encoding="utf-8"):
                logging.getLogger("pricing").info("row=1 %s", "x" * 150)
        self.assertIn("row=1", self.lines()[-1])


class FieldTests(unittest.TestCase):
    def test_values(self):
        self.assertEqual(kv(request_id=None, shop="H4-A1", price=None, dry_run=True), "request_id=- shop=H4-A1 dry_run=true")
        self.assertEqual(kv(request_id="", sku="a b"), 'request_id=- sku="a b"')
        self.assertEqual(kv(sku='x" code=OK\\'), r'sku="x\" code=OK\\"')
        self.assertEqual(kv(sku={"nested": "secret"}), "sku=<dict>")
        self.assertEqual(len(kv(sku="x" * 5000)), len("sku=") + 256)


class SettingsTests(unittest.TestCase):
    environ = {
        "SP_BASE_URL": "https://upstream.invalid", "SP_API_KEY": "k", "MCP_CLIENT_ID": "c", "MCP_CLIENT_TOKEN": "t",
        "PRICING_MYSQL_HOST": "db.invalid", "PRICING_MYSQL_USER": "u", "PRICING_MYSQL_PASSWORD": "p",
        "PRICING_MYSQL_DATABASE": "d", "PRICING_LOCAL_DIR": "local",
    }

    def test_defaults_and_overrides(self):
        for extra in ({}, {"LOG_LEVEL": "", "LOG_DIR": " "}):
            settings = load_settings(self.environ | extra)
            self.assertEqual((settings.log_level, settings.log_dir), ("INFO", Path("local/logs")))
        settings = load_settings(self.environ | {"LOG_LEVEL": "debug", "LOG_DIR": "elsewhere"})
        self.assertEqual((settings.log_level, settings.log_dir), ("DEBUG", Path("elsewhere")))

    def test_invalid_level_is_rejected(self):
        for value in ("verbose", "10", "NOTSET"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "LOG_LEVEL"):
                load_settings(self.environ | {"LOG_LEVEL": value})


class CallTests(LogCase):
    def setUp(self):
        super().setUp()
        self.access = ClientAccess("client-1", True, True, frozenset({"H4-A1"}), frozenset({"GB"}))
        self.service = Mock(spec=PricingService)
        self.args = {"shop": "H4-A1", "seller_sku": "DEMO-SKU", "marketplace": "GB"}
        self.update = self.args | {"request_id": "REQ-1", "approval_id": "APR-1", "operator_id": "OP-1",
                                   "new_price": "42.99"}
        logs.configure("INFO", self.dir)

    def call(self, tool, args):
        """调用一次工具，返回结果和新增的日志行。"""
        before = len(self.lines())
        result = call_pricing_tool(self.service, self.access, tool, args)
        return result, self.lines()[before:]

    def test_success(self):
        self.service.update_price.return_value = tool_result("PRICE_UPDATE_VALIDATED", "试运行校验通过", ok=True, data={
            "old_price": "49.99", "new_price": "42.99", "execution_status": "VALIDATED", "amazon_submission_id": None})
        _, lines = self.call(_UPDATE, self.update)
        self.assertEqual(len(lines), 1)
        self.assertRegex(lines[0], (
            r" INFO    mcp\.call tool=update_amazon_listing_price request_id=REQ-1 client=client-1 shop=H4-A1 "
            r"sku=DEMO-SKU site=GB approval_id=APR-1 operator_id=OP-1 dry_run=true old=49\.99 new=42\.99 "
            r"code=PRICE_UPDATE_VALIDATED status=VALIDATED cost_ms=\d+$"))

    def test_live_update_is_logged_once_with_its_final_result(self):
        workflow = Mock(spec=PricingWorkflow)
        workflow.accept.return_value = Mock(spec=TaskState, newly_enqueued=True, task=Mock(request_id="REQ-1"))
        final = tool_result("PRICE_UPDATE_CONFIRMED", "调价已生效", ok=True, data={
            "status": "SUCCESS", "old_price": "49.99", "amazon_submission_id": "s1"})
        before = len(self.lines())
        with patch("mcp_server.tools.wait_reply", AsyncMock(return_value=final)):
            call_pricing_tool(self.service, self.access, _UPDATE, self.update | {"dry_run": False}, workflow)
        lines = self.lines()[before:]
        self.assertEqual(len(lines), 1)
        self.assertRegex(lines[0], r" INFO    mcp\.call .*request_id=REQ-1 .* dry_run=false old=49\.99 new=42\.99 "
                         r"code=PRICE_UPDATE_CONFIRMED status=SUCCESS submission_id=s1 cost_ms=\d+$")
        self.service.update_price.assert_not_called()

    def test_query_without_request_id_uses_placeholder(self):
        self.service.get_price.return_value = tool_result(
            "PRICE_QUERY_SUCCESS", "ok", ok=True, data={"current_price": "49.99"})
        _, lines = self.call(_QUERY, self.args)
        self.assertEqual(len(lines), 1)
        self.assertIn(" request_id=- ", lines[0])
        self.assertIn(" price=49.99 ", lines[0])
        self.assertNotIn("dry_run", lines[0])

    def test_business_failures_are_warnings_with_reason(self):
        for code in ("FORBIDDEN", "REQUEST_ID_CONFLICT", "LISTING_BUSY", "UPSTREAM_RATE_LIMITED"):
            with self.subTest(code=code):
                self.service.update_price.return_value = tool_result(code, "原因说明")
                result, lines = self.call(_UPDATE, self.update)
                self.assertEqual(len(lines), 1)
                self.assertIn(" WARNING mcp.call ", lines[0])
                self.assertIn(f" dry_run=true new=42.99 code={result.structuredContent['code']} reason=原因说明 ", lines[0])

    def test_invalid_arguments(self):
        for tool, args, code in (
            (_UPDATE, self.update | {"seller_sku": "A\nB", "extra": "SECRET-VALUE"}, "INVALID_ARGUMENT"),
            (_UPDATE, {"new_price": {"deep": "SECRET-VALUE"}, "approval_id": 1, "operator_id": []}, "INVALID_ARGUMENT"),
            (_UPDATE, self.args, "APPROVAL_REQUIRED"),
            ("unknown\ntool", {}, "INVALID_ARGUMENT"),
        ):
            with self.subTest(args=args):
                result, lines = self.call(tool, args)
                self.assertEqual(result.structuredContent["code"], code)
                self.assertEqual(len(lines), 1)
                self.assertIn(f"code={code}", lines[0])
                self.assertNotIn("SECRET-VALUE", lines[0])
        self.service.update_price.assert_not_called()

    def test_unhandled_error_is_logged_once_and_still_raised(self):
        self.service.update_price.side_effect = RuntimeError("private detail")
        before = len(self.lines())
        with self.assertRaisesRegex(RuntimeError, "private detail"):
            call_pricing_tool(self.service, self.access, _UPDATE, self.update)
        lines = self.lines()[before:]
        self.assertEqual(len(lines), 1)
        self.assertIn(" ERROR   mcp.call ", lines[0])
        self.assertRegex(lines[0], r" request_id=REQ-1 .* error=RuntimeError at=\w+\.py:\d+ ")
        self.assertNotIn("private detail", lines[0])

    def test_logging_failure_never_changes_the_result(self):
        self.service.update_price.return_value = tool_result("PRICE_UPDATE_SUBMITTED", "ok", ok=True)
        expected = call_pricing_tool(self.service, self.access, _UPDATE, self.update)
        self.service.update_price.reset_mock()
        with patch("pricing.log_fields.kv", side_effect=RuntimeError("log bug")):
            self.assertEqual(call_pricing_tool(self.service, self.access, _UPDATE, self.update), expected)
        self.service.update_price.assert_called_once()
        self.assertIn("日志生成失败", self.terminal.getvalue())


if __name__ == "__main__":
    unittest.main()
