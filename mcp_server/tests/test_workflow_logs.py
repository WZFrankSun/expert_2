"""异步任务的最终结果日志（#24）：只在存库确认成功后输出，每个任务一条调价结果、一条回传结果。"""
import json
import logging
from contextlib import contextmanager
from unittest.mock import patch

from integrations.sp_http import UpstreamError
from pricing.db.errors import CommitUncertain
from pricing.operations import TaskAdmin
from test_fault_resume import ResumeTests as _ResumeCase
from test_workflow import WorkflowCase, quote, response

_OUTCOME, _DELIVERY = "pricing.outcome", "pricing.delivery"


@contextmanager
def captured(*extra):
    """收集两类结果日志，可额外指定日志名；没有任何输出时也不报错。"""
    records = []
    handler = logging.Handler()
    handler.emit = lambda record: records.append((record.name, record.levelname, record.getMessage()))
    loggers = [logging.getLogger(name) for name in (_OUTCOME, _DELIVERY, *extra)]
    levels = [logger.level for logger in loggers]
    for logger in loggers:
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    try:
        yield records
    finally:
        for logger, level in zip(loggers, levels):
            logger.removeHandler(handler)
            logger.setLevel(level)


class UpstreamTraceTests(WorkflowCase):
    def traces(self):
        history = TaskAdmin(self.pricing, self.access).history(self.task.request_id)
        return [(event["status"], json.loads(event["detail"])) for event in history if event["kind"] == "UPSTREAM"]

    def test_upstream_errors_are_recorded_by_stage_but_not_reported(self):
        failure = UpstreamError("x", http_status=200, server_code=70001, server_msg="线上回读失败 HTTP 404")
        self.upstream.get_item.side_effect = failure
        self.workflow.enqueue(self.task)
        with captured("pricing.upstream") as logs:
            for wait in (0, 2, 5, 10):
                self.run_step(wait)
            self.run_step()
        lines = [(level, line) for name, level, line in logs if name == "pricing.upstream"]
        self.assertEqual(len(lines), 4)
        self.assertEqual(lines[0], ("WARNING", 'request_id=test-request stage=PRECHECK http_status=200 server_code=70001 '
                                               'message="线上回读失败 HTTP 404"'))
        self.assertEqual(self.traces(), [("PRECHECK", {"stage": "PRECHECK", "http_status": 200, "server_code": 70001,
                                                       "message": "线上回读失败 HTTP 404"})] * 4)
        self.assertNotIn("线上回读失败", json.dumps(self.receiver.post.call_args.kwargs["json"], ensure_ascii=False))

    def test_submit_and_verify_errors_are_traced_once_each(self):
        self.upstream.modify_price.side_effect = UpstreamError("x", http_status=200, server_code=10500)
        self.workflow.enqueue(self.task)
        self.assertIsNone(self.run_step().outcome)
        self.upstream.get_item.side_effect = UpstreamError("x", http_status=200, server_code=20001)
        self.assertIsNone(self.run_step(2).outcome)
        self.upstream.get_item.side_effect = None
        self.assertIsNone(self.run_step(5).outcome)  # 读价恢复但未到目标价：不重复记录旧错误
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(10).outcome["status"], "CONFIRMED")
        self.assertEqual([(stage, trace["server_code"], trace["message"]) for stage, trace in self.traces()],
                         [("SUBMIT", 10500, "x"), ("VERIFY", 20001, "x")])
        result = self.pricing.store.get(self.access.client_id, self.task.request_id).result
        self.assertNotIn("upstream_error", result["data"])
        self.upstream.modify_price.assert_called_once()

    def test_timeouts_are_traced_with_a_plain_reason(self):
        self.upstream.get_item.side_effect = UpstreamError("Listing query timed out", timed_out=True)
        self.workflow.enqueue(self.task)
        self.run_step()
        self.assertEqual(self.traces(), [("PRECHECK", {"stage": "PRECHECK", "http_status": None, "server_code": None,
                                                       "message": "Listing query timed out"})])


class ResultLogTests(WorkflowCase):
    def drain(self, limit=20):
        for _ in range(limit):
            if not self.workflow.run_once():
                self.now += 10
                if not self.workflow.run_once():
                    return

    def test_confirmed_task_writes_one_line_of_each_kind(self):
        self.workflow.enqueue(self.task)
        with captured() as logs:
            self.run_step()
            self.assertEqual(logs, [])  # 已提交、待回查：中间步骤不记
            self.upstream.get_item.return_value = quote("42.99")
            self.drain()
        self.assertEqual(logs, [
            (_OUTCOME, "INFO", "request_id=test-request shop=H4-A1 sku=DEMO-SKU site=FR target=42.99 "
                               "status=CONFIRMED code=PRICE_UPDATE_CONFIRMED reason=已回查确认目标价"),
            (_DELIVERY, "INFO", "request_id=test-request status=DELIVERED attempts=1"),
        ])
        state = self.workflow.get(self.task.request_id)
        self.assertEqual((state.outcome["status"], state.delivery_status, state.delivery_attempts),
                         ("CONFIRMED", "DELIVERED", 1))

    def test_internal_error_is_logged_as_an_error(self):
        self.workflow.enqueue(self.task)
        with captured() as logs:
            with patch.object(self.pricing, "update_price", side_effect=ValueError("bug")):
                self.workflow.run_once()
            self.now += 31
            self.workflow.run_once()
        self.assertEqual([(name, level) for name, level, _ in logs][:1], [(_OUTCOME, "ERROR")])
        self.assertIn("status=FAILED code=INTERNAL_ERROR", logs[0][2])

    def test_corrupt_task_is_reported_once_and_stays_isolated(self):
        self.workflow.enqueue(self.task)
        self.direct("UPDATE pricing_tasks SET task='{}'")
        with self.assertLogs("pricing.workflow", "CRITICAL") as logs:
            for _ in range(4):
                self.workflow.run_once()
                self.now += 31
        self.assertEqual(len(logs.output), 1)
        self.assertIn(self.task.request_id, logs.output[0])
        self.assertEqual(self.direct("SELECT outcome, next_attempt_at FROM pricing_tasks"), (("null", None),))
        self.receiver.post.assert_not_called()

    def test_unknown_is_a_final_warning(self):
        self.workflow.enqueue(self.task)
        with captured() as logs:
            self.drain()
        self.assertEqual([(name, level) for name, level, _ in logs], [(_OUTCOME, "WARNING"), (_DELIVERY, "INFO")])
        self.assertIn("status=UNKNOWN code=PRICE_VERIFICATION_TIMEOUT", logs[0][2])

    def test_outcome_is_not_logged_until_saved(self):
        self.upstream.get_item.return_value = quote("42.99")
        self.workflow.enqueue(self.task)
        save = self.workflow.store.save

        def fail(state, **kwargs):
            if state.outcome is not None:
                raise CommitUncertain("lost")
            return save(state, **kwargs)

        with captured() as logs:
            with patch.object(self.workflow.store, "save", side_effect=fail):
                self.workflow.run_once()
            self.assertEqual(logs, [])
            self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
            self.drain()
        self.assertEqual([name for name, _, _ in logs], [_OUTCOME, _DELIVERY])
        self.assertIn("status=NO_CHANGE", logs[0][2])

    def test_rejected_save_is_not_logged(self):
        self.upstream.get_item.return_value = quote("42.99")
        self.workflow.enqueue(self.task)
        with captured() as logs, patch.object(self.workflow.store, "save", return_value=False):
            self.workflow.run_once()
        self.assertEqual(logs, [])

    def test_delivery_logs_only_the_last_attempt_and_manual_resend(self):
        self.upstream.get_item.return_value = quote("42.99")
        self.receiver.post.return_value = response(503)
        self.workflow.enqueue(self.task)
        with captured() as logs:
            self.drain()
            self.assertEqual(logs[1:], [
                (_DELIVERY, "ERROR", "request_id=test-request status=FAILED attempts=4 reason=HTTP_503")])
            TaskAdmin(self.pricing, self.access, can_resend=True, clock=lambda: self.now).resend("test-request", "ops")
            self.receiver.post.return_value = response(204)
            self.drain()
        self.assertEqual(logs[2:], [(_DELIVERY, "INFO", "request_id=test-request status=DELIVERED attempts=5")])
        self.upstream.modify_price.assert_not_called()

    def test_log_failure_never_repeats_a_price_change(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.upstream.get_item.return_value = quote("42.99")
        with patch("pricing.log_fields.kv", side_effect=RuntimeError("log bug")), \
                self.assertLogs("pricing", "ERROR") as logs:
            self.drain()
        self.assertTrue(all("日志生成失败" in line for line in logs.output))
        state = self.workflow.get(self.task.request_id)
        self.assertEqual((state.outcome["status"], state.delivery_status), ("CONFIRMED", "DELIVERED"))
        self.upstream.modify_price.assert_called_once()
        self.receiver.post.assert_called_once()


class PauseLimitLogTests(_ResumeCase):
    """暂停超限走另一条写入路径，同样在事务提交后记录。"""

    def expire(self):
        self.pause(0)
        self.upstream.get_item.side_effect = UpstreamError("offline", http_status=503)
        self.tick(1799)
        return self.tick(1800)

    def test_pause_limit_outcome(self):
        with captured() as logs:
            state = self.expire()
        self.assertEqual(state.outcome["code"], "SYSTEM_PAUSE_LIMIT")
        lines = [line for name, level, line in logs if name == _OUTCOME and level == "ERROR"]
        self.assertEqual(len(lines), 1)
        self.assertIn("status=FAILED code=SYSTEM_PAUSE_LIMIT", lines[0])

    def test_rolled_back_pause_limit_is_not_logged(self):
        with captured() as logs, patch.object(self.workflow.store, "event", side_effect=RuntimeError("rollback")):
            with self.assertRaisesRegex(RuntimeError, "rollback"):
                self.expire()
        self.assertEqual(logs, [])
        self.assertIsNone(self.workflow.get(self.task.request_id).outcome)


# 只复用夹具，不重复执行被继承用例。
for _name in [name for name in dir(_ResumeCase) if name.startswith("test_")]:
    setattr(PauseLimitLogTests, _name, None)
del _ResumeCase
