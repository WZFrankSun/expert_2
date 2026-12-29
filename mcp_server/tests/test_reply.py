"""一次正式改价当场返回成功或失败。时间由用例推进，等待期间后台照常运行。"""
import io
import json
import logging
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from dataclasses import asdict, replace
from functools import partial
from unittest.mock import DEFAULT, patch

import anyio
import pymysql

from integrations.sp_http import UpstreamError
from mcp_server.admin import main
from mcp_server.tools import answer_tool
from pricing.db.errors import CommitUncertain, DatabaseUnavailable
from pricing.dispatch import Dispatcher
from pricing.operations import TaskAdmin
from pricing.store import ExecutionStore
from pricing.workflow import MCP, PricingWorkflow, WorkflowPolicy, WorkflowStopped
from test_workflow import WorkflowCase, quote

UPDATE = "update_amazon_listing_price"


class ReplyCase(WorkflowCase):
    effect = None  # 受理后多少秒能读到目标价，None 表示一直读不到

    def setUp(self):
        super().setUp()
        self.policy = WorkflowPolicy()
        self.restart()
        self.sent = {}
        self.upstream.modify_price.side_effect = self.accepted
        self.upstream.get_item.side_effect = self.current

    def accepted(self, target, *args, **kwargs):
        self.sent[target.seller_sku] = self.now
        return {"status": "ACCEPTED", "submissionId": "s1"}

    def current(self, target, **kwargs):
        sent = self.sent.get(target.seller_sku)
        done = sent is not None and self.effect is not None and self.now >= sent + self.effect
        return quote("42.99" if done else "49.99")

    def advance(self, seconds):
        """推进时间，每到有任务到期的时刻就运行一次后台。"""
        end = self.now + seconds
        while True:
            while self.workflow.run_once():
                pass
            if self.now >= end:
                return
            due = self.direct("SELECT MIN(next_attempt_at) FROM pricing_tasks")[0][0]
            self.now = min(end, max(due or end, self.now + 0.05))

    async def sleep(self, seconds):
        self.advance(seconds)

    def answer(self, **changes):
        arguments = {k: v for k, v in asdict(replace(self.task, **changes)).items() if v is not None} | {"dry_run": False}
        return anyio.run(partial(answer_tool, self.pricing, self.access, UPDATE, arguments, self.workflow,
                                 clock=lambda: self.now, sleep=self.sleep))

    def call(self, **changes):
        self.started = self.now
        reply = self.answer(**changes)
        self.waited = self.now - self.started
        result = reply.structuredContent
        self.assertEqual(reply.isError, not result["ok"])
        self.assertEqual(result["data"].get("status", "FAILED"), "SUCCESS" if result["ok"] else "FAILED")
        self.assertNotIn("rerun", result["data"])
        return result

    @property
    def posts(self):
        return self.upstream.modify_price.call_count

    def outcome(self, request_id="test-request"):
        return self.workflow.get(request_id).outcome


class ReplyTests(ReplyCase):
    def test_success_returns_as_soon_as_target_is_read(self):
        self.effect = 8
        result = self.call()
        self.assertEqual((result["ok"], result["code"], result["data"]["actual_price"]),
                         (True, "PRICE_UPDATE_CONFIRMED", "42.99"))
        self.assertLessEqual(self.waited, 12)
        self.assertEqual(self.posts, 1)

    def test_accepted_but_unconfirmed_is_never_success(self):
        result = self.call()
        self.assertEqual((result["ok"], result["code"], result["message"], result["retryable"]), (
            False, "PRICE_VERIFICATION_TIMEOUT", "已提交改价，50 秒内未确认生效，请稍后重新发起", False))
        data = result["data"]
        self.assertEqual((data["request_id"], data["old_price"], data["target_price"], data["amazon_submission_id"]),
                         ("test-request", "49.99", "42.99", "s1"))
        self.assertEqual(self.waited, 50)

    def test_background_keeps_verifying_after_failed_reply(self):
        self.effect = 290
        self.assertFalse(self.call()["ok"])
        self.advance(300)
        self.assertEqual(self.outcome()["status"], "CONFIRMED")
        self.assertEqual(self.posts, 1)

    def test_unsent_task_is_cancelled_at_50_seconds(self):
        self.assertTrue(self.workflow.enqueue(replace(self.task, request_id="previous", approval_id="p")).newly_enqueued)
        self.advance(1)
        result = self.call()
        self.assertEqual((result["code"], result["message"], result["retryable"]), (
            "CANCELLED_BEFORE_SUBMISSION", "同商品上一次改价仍在处理，本次没有改价，请稍后重新发起", True))
        self.assertEqual(self.waited, 50)
        self.advance(1200)
        self.assertEqual(self.posts, 1)  # 只有上一条发出过改价

    def test_submission_racing_with_cancel_is_reported_as_submitted(self):
        cancel = self.workflow.cancel_unsent

        def submit_first(request_id):
            self.upstream.get_item.side_effect = self.current
            self.now += 0.1
            self.workflow.run_once()
            return cancel(request_id)

        self.workflow._policy = replace(self.policy, submission_retry_delays=(50.05, 1))
        self.upstream.get_item.side_effect = UpstreamError("busy", http_status=429)
        with patch.object(self.workflow, "cancel_unsent", side_effect=submit_first):
            result = self.call()
        self.assertEqual(result["code"], "PRICE_VERIFICATION_TIMEOUT")
        self.assertEqual(self.posts, 1)

    def test_outcome_saved_during_final_read_is_returned(self):
        cancel = self.workflow.cancel_unsent

        def confirm_first(request_id):
            result = cancel(request_id)
            self.effect = 0
            self.advance(60)
            return result

        with patch.object(self.workflow, "cancel_unsent", side_effect=confirm_first):
            result = self.call()
        self.assertEqual((result["ok"], result["code"]), (True, "PRICE_UPDATE_CONFIRMED"))

    def test_rejected_and_invalid_requests_return_immediately(self):
        self.upstream.modify_price.side_effect = None
        self.upstream.modify_price.return_value = {"status": "INVALID", "issues": [{"code": "90220", "message": "bad"}]}
        result = self.call()
        self.assertEqual((result["code"], result["data"]["rejection_reasons"][0]["code"]),
                         ("PRICE_UPDATE_REJECTED", "90220"))
        self.assertLessEqual(self.waited, 1)
        self.assertEqual(self.call(request_id="bad", shop="H1-A1")["code"], "FORBIDDEN")
        self.assertEqual(self.waited, 0)

    def test_no_callback_required(self):
        self.effect = 3
        self.workflow = PricingWorkflow(self.pricing, self.access, None, policy=self.policy, clock=lambda: self.now)
        self.assertEqual(self.call()["code"], "PRICE_UPDATE_CONFIRMED")
        self.receiver.post.assert_not_called()

    def test_callback_still_posts_after_success_reply(self):
        self.effect = 3
        result = self.call()
        self.advance(2)
        self.receiver.post.assert_called_once()
        self.assertEqual(self.receiver.post.call_args.kwargs["json"], result["data"])

    def test_callback_posts_late_success_after_failed_reply(self):
        self.effect = 290
        self.assertFalse(self.call()["ok"])
        self.receiver.post.assert_not_called()
        self.advance(300)
        self.receiver.post.assert_called_once()
        self.assertEqual(self.receiver.post.call_args.kwargs["json"]["status"], "SUCCESS")
        self.assertEqual(self.posts, 1)

    def test_stopped_background_ends_the_wait(self):
        async def stop(seconds):
            self.now += seconds
            self.workflow._stopped = True

        with patch.object(self, "sleep", stop), self.assertRaises(WorkflowStopped):
            self.answer()
        self.assertEqual(self.now, 101)

    def test_short_storage_failure_does_not_end_the_wait(self):
        self.effect = 8
        read, failures = self.workflow.get, iter([DatabaseUnavailable("down")] * 3)

        def flaky(request_id):
            for error in failures:
                raise error
            return read(request_id)

        with patch.object(self.workflow, "get", side_effect=flaky):
            self.assertTrue(self.call()["ok"])

    def test_deadlock_while_cancelling_is_retried(self):
        """取消与提交同时锁定任务时，数据库会回滚其中一方。"""
        self.policy = replace(self.policy, submission_retry_delays=(600,))
        self.restart()
        self.upstream.get_item.side_effect = UpstreamError("busy", http_status=429)
        cancel = self.workflow.cancel_unsent
        with patch.object(self.workflow, "cancel_unsent", side_effect=[DatabaseUnavailable("deadlock"), DEFAULT],
                          wraps=cancel):
            result = self.call()
        self.assertEqual((result["code"], self.waited, self.posts), ("CANCELLED_BEFORE_SUBMISSION", 51, 0))


class LateSuccessTests(ReplyCase):
    """已返回失败、之后又生效：平台不会收到更正，由内部日志和运维清单提醒。"""

    def setUp(self):
        super().setUp()
        self.logs = self.enterContext(patch("pricing.log_fields._LATE"))
        self.admin = TaskAdmin(self.pricing, self.access, clock=lambda: self.now)

    def late(self):
        lines = [call.args[2] for call in self.logs.log.call_args_list if call.args[0] == logging.ERROR]
        self.assertEqual(len(lines), self.logs.log.call_count)
        listed = [row["request_id"] for row in self.admin.tasks("late")]
        self.assertEqual(len(lines), len(listed))
        return lines, listed

    def test_effective_after_failed_reply_is_reported_once(self):
        self.effect = 290
        self.assertFalse(self.call()["ok"])
        self.assertEqual(self.late(), ([], []))
        self.advance(400)
        self.assertEqual(self.late(), (
            ["request_id=test-request shop=H4-A1 sku=DEMO-SKU site=FR target=42.99 code=PRICE_UPDATE_CONFIRMED"],
            ["test-request"]))
        finished = self.direct("SELECT event_at FROM workflow_events WHERE kind='OUTCOME'")[0][0]
        self.assertEqual(self.admin.tasks("late")[0]["since"], finished)

    def test_command_line_lists_late_success(self):
        self.effect = 290
        self.assertFalse(self.call()["ok"])
        self.advance(400)
        env = {
            "MCP_ENABLED": "false", "WORKFLOW_ENABLED": "true", **self.db_env(),
            "SP_BASE_URL": "http://example.invalid", "SP_API_KEY": "test-key", "MCP_CLIENT_ID": self.access.client_id,
            "MCP_READ_ENABLED": "true", "MCP_WRITE_ENABLED": "true", "MCP_ALLOWED_SHOPS": "H4-A1",
            "MCP_ALLOWED_MARKETPLACES": "FR",
        }
        with patch.dict(os.environ, env, clear=True), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main(["list", "late"]), 0)
        self.assertEqual([row["request_id"] for row in json.loads(output.getvalue())], ["test-request"])

    def test_nothing_is_reported_when_reply_was_right(self):
        self.effect = 3
        self.assertTrue(self.call()["ok"])
        self.effect = None
        self.assertFalse(self.call(request_id="never", approval_id="n", seller_sku="N")["ok"])
        self.advance(900)
        self.assertEqual(self.outcome("never")["code"], "PRICE_VERIFICATION_TIMEOUT")
        self.assertEqual(self.late(), ([], []))

    def test_failure_before_reopen_is_not_reported(self):
        """取消后重新执行并当场返回成功，不算返回失败后又生效。"""
        self.workflow.enqueue(self.task, source=MCP)
        self.workflow.store.reply_unconfirmed(self.access.client_id, "test-request", self.now)
        self.workflow.settle_reply("test-request")
        self.effect = 3
        self.assertTrue(self.call()["ok"])
        self.assertEqual(self.late(), ([], []))

    def test_reply_and_conclusion_saved_together_never_miss(self):
        """到期答复与保存结论同时发生：要么返回成功，要么有提醒。"""
        for index in range(12):
            with self.subTest(index):
                before = len(self.late()[0])
                task = replace(self.task, request_id=f"r{index}", approval_id=f"a{index}", seller_sku=f"S{index}")
                self.effect = None
                self.workflow.enqueue(task, source=MCP)
                self.workflow.run_once()
                self.effect, self.now = 0, self.now + 5
                with ThreadPoolExecutor(2) as pool:
                    reply = pool.submit(self.workflow.settle_reply, task.request_id)
                    pool.submit(self.workflow.run_once).result()
                    ok = reply.result()["ok"]
                self.advance(30)
                self.assertEqual(self.outcome(task.request_id)["status"], "CONFIRMED")
                self.assertEqual(len(self.late()[0]) - before, 0 if ok else 1)

    def test_success_after_protocol_error_is_reported(self):
        """到期时数据库不可用，平台收到协议错误；正在执行的回查随后存下成功结论。"""
        self.workflow.enqueue(self.task, source=MCP)
        self.advance(1)
        self.now += 5
        lease = self.workflow.store.claim_due(self.access.client_id, self.now, "VERIFY")
        with patch.object(self.workflow, "cancel_unsent", side_effect=DatabaseUnavailable("down")), \
                self.assertRaises(DatabaseUnavailable), self.workflow.waiting("test-request"):
            self.workflow.settle_reply("test-request")
        self.effect = 0
        self.workflow._execute(lease)
        self.assertEqual(self.outcome()["status"], "CONFIRMED")
        self.advance(30)
        self.assertEqual(self.late()[1], ["test-request"])

    def test_reply_saved_without_confirmation_is_reported_once(self):
        """“已返回失败”已存下、只是没收到确认：之后生效只提醒一次。"""
        self.workflow.enqueue(self.task, source=MCP)
        self.advance(1)
        self.now += 5
        lease = self.workflow.store.claim_due(self.access.client_id, self.now, "VERIFY")
        save = self.workflow.store.reply_unconfirmed

        def lost(*args):
            save(*args)
            raise CommitUncertain("lost")

        with patch.object(self.workflow.store, "reply_unconfirmed", side_effect=lost), \
                self.assertRaises(CommitUncertain), self.workflow.waiting("test-request"):
            self.workflow.settle_reply("test-request")
        self.effect = 0
        self.workflow._execute(lease)
        self.advance(30)
        self.assertEqual(self.late()[1], ["test-request"])

    def test_effective_after_answering_a_resend_is_reported(self):
        """第一次请求断线后用原编号再发，得到“仍在处理”的失败，之后改价生效。"""
        self.effect = 8
        self.workflow.enqueue(self.task, source=MCP)
        self.advance(2)
        self.assertEqual(self.call()["code"], "LISTING_BUSY")
        self.advance(60)
        self.assertEqual(self.late()[1], ["test-request"])

    def test_storage_error_while_checking_does_not_affect_the_task(self):
        self.effect = 290
        self.assertFalse(self.call()["ok"])
        with patch.object(self.workflow.store, "answered_failed", side_effect=DatabaseUnavailable("down")), \
                self.assertLogs("pricing.workflow", "ERROR") as logs:
            self.advance(400)
        self.assertEqual(len(logs.output), 1)
        self.assertIn("test-request", logs.output[0])
        self.receiver.post.assert_called_once()
        self.assertEqual(self.outcome()["status"], "CONFIRMED")
        self.assertEqual(len(self.admin.tasks("late")), 1)


class SameIdTests(ReplyCase):
    """同一个请求编号再次发来：不等待，也不产生第二次改价。"""

    def failed(self, **changes):
        """第一次已返回失败，之后满 15 分钟释放。"""
        self.assertFalse(self.call(**changes)["ok"])
        self.advance(900)
        self.assertEqual(self.outcome()["code"], "PRICE_VERIFICATION_TIMEOUT")

    def again(self, **changes):
        result = self.call(**changes)
        self.assertEqual(self.waited, 0)
        self.assertLessEqual(self.posts, 1)
        return result

    def test_in_progress_fails_immediately(self):
        def busy(*args, **kwargs):
            result = self.again()
            self.assertEqual((result["code"], result["message"], result["retryable"]),
                             ("LISTING_BUSY", "该编号的改价仍在处理中，请稍后再试", True))

        def submitting(target, *args, **kwargs):
            busy()
            return self.accepted(target)

        self.workflow.enqueue(self.task)
        busy()  # 排队
        self.upstream.get_item.side_effect = UpstreamError("busy", http_status=429)
        self.advance(1)
        busy()  # 预查等待重试
        self.upstream.get_item.side_effect = self.current
        self.upstream.modify_price.side_effect = submitting
        self.advance(3)
        busy()  # 回查
        self.effect = 0
        self.advance(10)
        self.assertEqual((self.outcome()["status"], self.posts), ("CONFIRMED", 1))
        self.assertFalse(self.workflow.store.answered_failed(self.access.client_id, "test-request"))  # Kafka 任务另有回传

    def test_conclusion_saved_while_answering_is_returned(self):
        self.effect = 3
        self.workflow.enqueue(self.task, source=MCP)
        self.advance(1)
        source = self.workflow.store.source

        def confirm_first(*args):
            self.advance(10)
            return source(*args)

        with patch.object(self.workflow.store, "source", side_effect=confirm_first):
            result = self.answer().structuredContent
        self.assertEqual((result["ok"], result["code"]), (True, "PRICE_UPDATE_CONFIRMED"))

    def test_after_success_returns_the_same_success(self):
        self.effect = 3
        first = self.call()
        self.upstream.get_item.reset_mock()
        self.assertEqual(self.again(), first)
        self.upstream.get_item.assert_not_called()

    def test_succeeds_when_price_reached_target_after_release(self):
        self.failed()
        self.effect = 0
        saved = self.outcome()
        result = self.again()
        self.assertEqual((result["ok"], result["code"]), (True, "PRICE_ALREADY_AT_TARGET"))
        data = result["data"]
        self.assertEqual((data["code"], data["actual_price"], data["actual_currency"]),
                         ("PRICE_ALREADY_AT_TARGET", "42.99", "EUR"))
        self.assertEqual(self.outcome(), saved)
        self.advance(5)
        self.receiver.post.assert_called_once()

    def test_fails_when_price_differs_after_release(self):
        self.failed()
        result = self.again()
        self.assertEqual((result["code"], result["message"], result["retryable"]), (
            "PRICE_VERIFICATION_TIMEOUT", "该编号的改价已结束且未成功，请用新的请求编号和审批编号重新发起", False))
        self.assertEqual(result["data"]["message"], result["message"])

    def test_read_failure_keeps_the_saved_failure(self):
        self.failed()
        self.upstream.get_item.side_effect = UpstreamError("busy", http_status=503)
        self.assertEqual(self.again()["code"], "PRICE_VERIFICATION_TIMEOUT")

    def test_other_currency_is_not_success(self):
        self.failed()
        self.upstream.get_item.side_effect = None
        self.upstream.get_item.return_value = quote("42.99", currency="GBP")
        self.assertEqual(self.again()["code"], "PRICE_VERIFICATION_TIMEOUT")

    def test_different_arguments_conflict(self):
        self.workflow.enqueue(self.task)
        self.assertEqual(self.again(new_price="39.99")["code"], "REQUEST_ID_CONFLICT")
        self.effect = 3
        self.advance(20)
        self.assertEqual(self.outcome()["status"], "CONFIRMED")


class AbandonedTests(ReplyCase):
    """没有得到明确答复的请求，平台会当作失败处理，后台不能再悄悄改价。"""

    def setUp(self):
        super().setUp()
        self.upstream.get_item.side_effect = UpstreamError("busy", http_status=429)
        self.policy = replace(self.policy, submission_retry_delays=(600,))
        self.restart()

    def recover(self):
        self.upstream.get_item.side_effect = self.current
        self.advance(700)

    def test_storage_failure_at_the_deadline_cancels_before_any_later_submission(self):
        with patch.object(self.workflow, "cancel_unsent", side_effect=DatabaseUnavailable("down")) as cancel, \
                self.assertRaises(DatabaseUnavailable):
            self.answer()
        self.assertEqual((cancel.call_count, self.now), (3, 152.0))  # 平台 60 秒超时前结束重试
        self.recover()
        self.assertEqual((self.outcome()["code"], self.posts), ("CANCELLED_BEFORE_SUBMISSION", 0))

    def test_uncertain_enqueue_is_cancelled(self):
        enqueue = self.workflow.store.enqueue

        def lost_reply(*args, **kwargs):
            enqueue(*args, **kwargs)
            raise CommitUncertain("lost")

        with patch.object(self.workflow.store, "enqueue", side_effect=lost_reply), self.assertRaises(CommitUncertain):
            self.answer()
        self.recover()
        self.assertEqual((self.outcome()["code"], self.posts), ("CANCELLED_BEFORE_SUBMISSION", 0))

    def test_one_failed_cancel_does_not_block_other_tasks(self):
        self.workflow._unsettled.update({"missing", "broken", "test-request"})
        self.workflow.enqueue(self.task, source=MCP)
        self.workflow.enqueue(replace(self.task, request_id="broken", approval_id="b", seller_sku="B"), source=MCP)
        self.direct("UPDATE pricing_tasks SET task='{}' WHERE request_id='broken'")
        self.recover()
        self.assertEqual((self.workflow._unsettled, self.posts), (set(), 0))
        self.assertEqual(self.outcome()["code"], "CANCELLED_BEFORE_SUBMISSION")

    def test_lock_contention_does_not_pause_the_service(self):
        """善后时遇到死锁只推迟这一轮，不能当作数据库故障暂停全部任务。"""
        self.upstream.get_item.side_effect = self.current
        self.workflow.enqueue(self.task, source=MCP)
        self.workflow._unsettled.add("test-request")
        dispatcher = Dispatcher(self.workflow)
        self.addCleanup(dispatcher.close)
        deadlock = pymysql.err.OperationalError(1213, "Deadlock found")
        with patch.object(ExecutionStore, "cancel_precheck", side_effect=deadlock), \
                self.assertRaises(pymysql.err.OperationalError):
            dispatcher.tick(self.now)
        self.assertTrue(dispatcher.faults.allow("DB", self.now))
        dispatcher.tick(self.now)
        dispatcher.drain()
        self.assertEqual((self.outcome()["code"], self.posts), ("CANCELLED_BEFORE_SUBMISSION", 0))

    def test_uncertain_duplicate_never_cancels_a_kafka_task(self):
        self.workflow.enqueue(self.task)
        with patch.object(self.workflow.store, "enqueue", side_effect=CommitUncertain("lost")), \
                self.assertRaises(CommitUncertain):
            self.answer()
        self.effect = 0
        self.recover()
        self.assertEqual((self.outcome()["status"], self.posts), ("CONFIRMED", 1))

    def test_earlier_mark_does_not_cancel_a_reopened_task(self):
        self.workflow.enqueue(self.task, source=MCP)
        self.workflow.settle_reply("test-request")
        self.workflow._unsettled.add("test-request")  # 上一次的取消已保存，但当时没有收到数据库确认
        self.upstream.get_item.side_effect = self.current
        self.effect = 3
        self.assertTrue(self.call()["ok"])
        self.assertEqual(self.posts, 1)


class RestartTests(ReplyCase):
    """重启后，重启前收到的 MCP 请求已没有人在等：没提交的取消，已提交的继续回查。"""
    effect = 3

    def restarted(self, seconds=60):
        self.now += 1
        self.restart()
        self.advance(seconds)

    def replies(self):
        return self.direct("SELECT COUNT(*) FROM workflow_events WHERE kind='REPLY' AND status='FAILED'")[0][0]

    def test_queued_request_is_cancelled_and_can_run_again(self):
        self.workflow.enqueue(self.task, source=MCP)
        self.restarted()
        self.assertEqual((self.outcome()["code"], self.posts), ("CANCELLED_BEFORE_SUBMISSION", 0))
        self.receiver.post.assert_not_called()
        self.assertTrue(self.call()["ok"])
        self.assertEqual(self.posts, 1)

    def test_queued_request_is_cancelled_after_answering_a_resend(self):
        self.workflow.enqueue(self.task, source=MCP)
        self.assertEqual(self.answer().structuredContent["code"], "LISTING_BUSY")
        self.restarted()
        self.assertEqual((self.outcome()["code"], self.posts), ("CANCELLED_BEFORE_SUBMISSION", 0))

    def test_submitted_request_keeps_verifying(self):
        self.workflow.enqueue(self.task, source=MCP)
        self.workflow.run_once()
        self.assertEqual(self.posts, 1)
        self.restarted()
        self.assertEqual((self.outcome()["status"], self.posts, self.replies()), ("CONFIRMED", 1, 1))
        self.receiver.post.assert_called_once()

    def test_request_already_answered_is_not_answered_again(self):
        self.effect = 290
        self.assertFalse(self.call()["ok"])
        self.restarted(300)
        self.assertEqual((self.outcome()["status"], self.replies()), ("CONFIRMED", 1))

    def test_kafka_task_is_not_affected(self):
        self.workflow.enqueue(self.task)
        self.restarted()
        self.assertEqual((self.outcome()["status"], self.posts, self.replies()), ("CONFIRMED", 1, 0))

    def test_request_received_after_restart_is_not_affected(self):
        self.now += 1
        self.restart()
        self.assertTrue(self.call()["ok"])
        self.assertEqual((self.posts, self.replies()), (1, 0))

    def test_request_received_by_the_old_instance_during_startup(self):
        """新实例已创建但还没取得实例锁时，旧实例仍可能收到请求。"""
        self.now += 5
        self.workflow.enqueue(self.task, source=MCP)
        self.now += 5

        async def serve():
            async with anyio.create_task_group() as workers:
                workers.start_soon(self.workflow.run)
                with anyio.fail_after(20):
                    while self.outcome() is None:
                        await anyio.sleep(0.05)
                workers.cancel_scope.cancel()

        anyio.run(serve)
        self.assertEqual((self.outcome()["code"], self.posts), ("CANCELLED_BEFORE_SUBMISSION", 0))


if __name__ == "__main__":
    unittest.main()
