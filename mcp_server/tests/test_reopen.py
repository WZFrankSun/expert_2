"""没提交而取消的、查价连续失败的，用原编号重新执行；其余情况不重新执行。每条都核对改价总次数。"""
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import replace
from threading import Event, Thread
from types import SimpleNamespace
from unittest.mock import Mock, patch

from integrations.sp_http import UpstreamError
from pricing.approval import review_inventory
from pricing.db.errors import CommitUncertain
from pricing.db.tx import tx
from pricing.operations import TaskAdmin
from pricing.workflow import MCP
from test_reply import ReplyCase
from test_workflow import quote

BUSY = {"http_status": 429}
# 三种会重试的查价失败：HTTP 状态或刊登平台业务错误码 -> 对外原因码。
READ_ERRORS = {"UPSTREAM_READ_FAILED": {"http_status": 503}, "UPSTREAM_RATE_LIMITED": BUSY,
               "UPSTREAM_AUTH_FAILED": {"http_status": 200, "server_code": 20001}}


class ReopenCase(ReplyCase):
    effect = 3

    def read_fails(self, **error):
        self.upstream.get_item.side_effect = UpstreamError("busy", **error)

    def read_recovers(self):
        self.upstream.get_item.side_effect = self.current

    def cancelled_in_queue(self):
        """第一次一直排队，等待到期时取消。"""
        self.assertTrue(self.workflow.enqueue(self.task, source=MCP).newly_enqueued)
        self.assertEqual(self.workflow.settle_reply(self.task.request_id)["code"], "CANCELLED_BEFORE_SUBMISSION")

    def cancelled_after_read_error(self):
        """第一次查价限流，等待重试时到期取消。"""
        self.workflow._policy = replace(self.policy, submission_retry_delays=(600,))
        self.read_fails(**BUSY)
        self.assertEqual(self.call()["code"], "CANCELLED_BEFORE_SUBMISSION")
        self.workflow._policy = self.policy
        self.read_recovers()

    def confirmed(self):
        result = self.call()
        self.assertEqual((result["ok"], result["code"], self.posts), (True, "PRICE_UPDATE_CONFIRMED", 1))

    def reopened(self):
        return self.direct("SELECT COUNT(*) FROM workflow_events WHERE kind='ENQUEUE' AND status='REOPENED'")[0][0]


class ReopenTests(ReopenCase):
    def test_cancelled_in_queue_runs_again(self):
        self.cancelled_in_queue()
        self.confirmed()

    def test_cancelled_after_read_error_runs_again(self):
        self.cancelled_after_read_error()
        self.assertEqual(self.workflow.get("test-request").submission_attempts, 1)
        self.confirmed()
        self.assertEqual(self.workflow.get("test-request").submission_attempts, 0)

    def test_read_failure_runs_again(self):
        for code, error in READ_ERRORS.items():
            with self.subTest(code):
                changes = {"request_id": code, "approval_id": code, "seller_sku": code}
                self.read_fails(**error)
                result = self.call(**changes)
                self.assertEqual((result["code"], result["retryable"], result["data"]["status"]), (code, True, "FAILED"))
                self.assertLess(self.waited, 20)
                self.read_recovers()
                before = self.posts
                self.assertEqual(self.call(**changes)["code"], "PRICE_UPDATE_CONFIRMED")
                self.assertEqual(self.posts, before + 1)

    def test_repeated_read_failures_can_run_again(self):
        self.read_fails(http_status=503)
        for _ in range(2):
            self.assertEqual(self.call()["code"], "UPSTREAM_READ_FAILED")
        self.read_recovers()
        self.confirmed()

    def test_failures_after_submitting_never_reopen(self):
        self.upstream.modify_price.side_effect = UpstreamError("denied", http_status=401, known_not_submitted=True)
        first = self.call()
        self.assertEqual((first["code"], first["retryable"]), ("UPSTREAM_AUTH_FAILED", False))
        self.upstream.modify_price.side_effect = self.accepted
        self.assertEqual(self.call()["code"], "UPSTREAM_AUTH_FAILED")
        self.assertEqual((self.posts, self.reopened()), (1, 0))

    def test_other_precheck_failures_never_reopen(self):
        cases = {
            "UPSTREAM_FORBIDDEN": UpstreamError("denied", http_status=403),
            "PRICE_NOT_AVAILABLE": lambda *_, **__: {"attributes": {}},
            "PRICE_CHANGED_SINCE_APPROVAL": lambda *_, **__: quote("48.99"),
        }
        for code, reply in cases.items():
            with self.subTest(code):
                changes = {"request_id": code, "approval_id": code, "seller_sku": code}
                if code == "PRICE_CHANGED_SINCE_APPROVAL":
                    changes["expected_current_price"] = "49.99"
                self.upstream.get_item.side_effect = reply
                self.assertEqual(self.call(**changes)["code"], code)
                self.read_recovers()
                again = self.call(**changes)
                self.assertEqual((again["code"], again["retryable"], self.waited), (code, False, 0))
        self.assertEqual((self.posts, self.reopened()), (0, 0))

    def test_internal_error_never_reopens(self):
        self.workflow.enqueue(self.task, source=MCP)
        self.direct("UPDATE pricing_tasks SET next_attempt_at=NULL")
        self.direct("INSERT INTO workflow_events (client_id, request_id, event_at, kind, status, detail) "
                    "VALUES (%s, 'test-request', 100, 'FAULT', 'ISOLATED', 'KeyError')", (self.access.client_id,))
        self.advance(1)
        self.advance(40)
        self.assertEqual(self.outcome()["code"], "INTERNAL_ERROR")
        self.assertEqual(self.call()["code"], "INTERNAL_ERROR")
        self.assertEqual((self.posts, self.reopened()), (0, 0))

    def test_can_be_cancelled_again_after_reopen(self):
        for first in (self.cancelled_in_queue, self.cancelled_after_read_error):
            with self.subTest(first.__name__):
                self.task = replace(self.task, request_id=first.__name__, approval_id=first.__name__,
                                    seller_sku=first.__name__)
                first()
                before = self.posts
                self.cancelled_after_read_error()
                self.assertEqual((self.posts, self.reopened() > 0), (before, True))
                self.assertEqual(self.call()["code"], "PRICE_UPDATE_CONFIRMED")
                self.assertEqual(self.posts, before + 1)

    def test_reopen_rechecks_current_price(self):
        self.cancelled_in_queue()
        self.upstream.get_item.side_effect = lambda *_, **__: quote("42.99")
        result = self.call()
        self.assertEqual((result["ok"], result["code"]), (True, "PRICE_ALREADY_AT_TARGET"))
        self.task = replace(self.task, request_id="other", approval_id="other", expected_current_price="49.99")
        self.cancelled_in_queue()
        self.upstream.get_item.side_effect = lambda *_, **__: quote("45.99")
        self.assertEqual(self.call()["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.assertEqual(self.posts, 0)

    def test_reopen_waits_for_other_request_on_same_listing(self):
        self.cancelled_in_queue()
        self.effect = 8
        self.workflow.enqueue(replace(self.task, request_id="other", approval_id="other", new_price="42.99"))
        self.advance(1)
        self.assertEqual(self.posts, 1)
        result = self.call()  # 另一条生效后才轮到这一条，此时现价已是目标价
        self.assertEqual((result["code"], self.posts), ("PRICE_ALREADY_AT_TARGET", 1))

    def test_two_simultaneous_resends_run_once(self):
        self.cancelled_in_queue()
        with ThreadPoolExecutor(2) as pool:
            states = list(pool.map(lambda _: self.workflow.enqueue(self.task, source=MCP), range(2)))
        self.assertEqual(Counter(state.newly_enqueued for state in states), {True: 1, False: 1})
        self.assertEqual(self.call()["code"], "LISTING_BUSY")
        self.advance(20)
        self.assertEqual((self.outcome()["status"], self.posts, self.reopened()), ("CONFIRMED", 1, 1))

    def test_kafka_redelivery_never_reopens(self):
        self.cancelled_in_queue()
        self.assertFalse(self.workflow.enqueue(self.task).newly_enqueued)
        self.advance(60)
        self.assertEqual((self.outcome()["status"], self.posts), ("CANCELLED", 0))

    def test_kafka_task_is_never_reopened_by_mcp(self):
        self.read_fails(http_status=503)
        self.workflow.enqueue(self.task)
        self.advance(30)
        self.assertEqual(self.outcome()["code"], "UPSTREAM_READ_FAILED")
        self.read_recovers()
        self.assertEqual(self.call()["code"], "UPSTREAM_READ_FAILED")
        self.assertEqual((self.waited, self.posts, self.reopened()), (0, 0, 0))

    def test_different_arguments_never_reopen(self):
        self.cancelled_in_queue()
        self.assertEqual(self.call(new_price="39.99")["code"], "REQUEST_ID_CONFLICT")
        self.assertEqual((self.posts, self.reopened()), (0, 0))

    def test_approval_used_meanwhile_is_rejected(self):
        self.cancelled_in_queue()
        self.assertTrue(self.call(request_id="other")["ok"])
        self.sent.clear()  # 之后现价又变回原价
        result = self.call()
        self.assertEqual((result["code"], self.posts), ("APPROVAL_CONSUMED", 1))

    def test_unexpected_records_block_reopen(self):
        """上一次的记录与“没有提交”不符时整体回滚，不重新执行。"""
        self.cancelled_in_queue()
        self.direct("UPDATE approval_executions SET consumption='CONSUMED'")
        saved = self.outcome()
        self.assertEqual(self.call()["code"], "REQUEST_ID_CONFLICT")
        self.advance(60)
        self.assertEqual((self.outcome(), self.posts, self.reopened()), (saved, 0, 0))
        self.assertEqual(self.direct("SELECT COUNT(*) FROM executions")[0][0], 1)

    def test_only_final_result_is_posted(self):
        self.cancelled_after_read_error()
        self.read_fails(http_status=503)
        self.assertEqual(self.call()["code"], "UPSTREAM_READ_FAILED")
        self.read_recovers()
        self.advance(5)
        self.receiver.post.assert_not_called()
        self.confirmed()
        self.advance(5)
        self.receiver.post.assert_called_once()
        self.assertEqual(self.receiver.post.call_args.kwargs["json"]["status"], "SUCCESS")

    def test_kafka_read_failure_is_still_posted(self):
        self.read_fails(http_status=503)
        self.workflow.enqueue(self.task)
        self.advance(30)
        self.receiver.post.assert_called_once()
        self.assertEqual(self.receiver.post.call_args.kwargs["json"]["code"], "UPSTREAM_READ_FAILED")


class ReopenedRecordTests(ReopenCase):
    """重新执行后，旧线程和各处统计都不能把两次执行混在一起。"""

    def restart_execution(self):
        """在上一次的查价线程返回之前取消并重新执行。"""
        self.workflow.settle_reply("test-request")
        self.assertTrue(self.workflow.enqueue(self.task, source=MCP).newly_enqueued)

    def occupied(self):
        return self.direct("SELECT status, occupied, retry_precheck FROM executions")[0]

    def late_worker(self, reply):
        """上一次的查价在重新执行的查价期间才返回，reply 决定它返回报价还是抛出异常。"""
        reading, finish = Event(), Event()
        runner = Thread(target=self.workflow.run_once)

        def second(*args, **kwargs):
            reading.set()
            finish.wait(10)
            return quote("49.99")

        def first(*args, **kwargs):
            self.restart_execution()
            self.upstream.get_item.side_effect = second
            runner.start()
            self.assertTrue(reading.wait(10))
            return reply()

        self.workflow.enqueue(self.task, source=MCP)
        self.upstream.get_item.side_effect = first
        self.workflow.run_once()
        occupied = self.occupied()
        finish.set()
        runner.join(10)
        self.assertEqual(occupied, ("PRECHECK", 1, 0))
        self.assertEqual((self.occupied()[0], self.posts), ("SUBMITTED", 1))
        self.read_recovers()
        self.advance(20)
        self.assertEqual((self.outcome()["status"], self.posts), ("CONFIRMED", 1))

    def test_late_worker_cannot_disturb_a_running_precheck(self):
        self.late_worker(lambda: quote("49.99"))

    def test_late_worker_error_cannot_disturb_a_running_precheck(self):
        self.late_worker(Mock(side_effect=RuntimeError("late")))

    def test_late_worker_cannot_disturb_a_staged_submission(self):
        permit = Mock()
        permit.bind.return_value = self.upstream

        def late(*args, **kwargs):
            self.restart_execution()
            self.read_recovers()
            lease = self.workflow.store.claim_due(self.access.client_id, self.now, "PRECHECK")
            self.workflow._execute(lease, permit)  # 查价完成，等待提交额度
            self.assertIsNotNone(self.workflow.get("test-request").post_epoch)
            return quote("49.99")

        self.workflow.enqueue(self.task, source=MCP)
        self.upstream.get_item.side_effect = late
        self.workflow.run_once()
        self.assertEqual(self.occupied(), ("PRECHECK", 1, 0))
        lease = self.workflow.store.claim_due(self.access.client_id, self.now, "PRECHECK")
        self.workflow._execute(lease, permit)
        self.advance(20)
        self.assertEqual((self.outcome()["status"], self.posts), ("CONFIRMED", 1))

    def test_late_unsent_mark_cannot_close_a_new_submission(self):
        """上一次提交前断线的线程晚到，不能把新一次已发出的改价记成没有发送。"""
        permit = Mock()
        permit.bind.return_value = self.upstream
        saving, finish = Event(), Event()

        def step():
            self.workflow._execute(self.workflow.store.claim_due(self.access.client_id, self.now, "PRECHECK"), permit)

        def rolled_back(*args):
            saving.set()
            finish.wait(10)
            raise CommitUncertain("rolled back")

        def late_step():
            with suppress(CommitUncertain):
                step()

        def post(target, *args, **kwargs):
            finish.set()
            old.join(10)
            return self.accepted(target)

        self.workflow.enqueue(self.task, source=MCP)
        step()  # 查价完成，等待提交
        old = Thread(target=late_step)
        with patch.object(self.pricing.store, "start_ready", side_effect=rolled_back):
            old.start()
            self.assertTrue(saving.wait(10))
            self.restart_execution()
        self.read_recovers()
        self.upstream.modify_price.side_effect = post
        step()
        step()
        self.advance(20)
        self.assertEqual((self.outcome()["status"], self.posts), ("CONFIRMED", 1))
        self.assertEqual(self.direct("SELECT consumption FROM approval_executions"), (("CONSUMED",),))

    def test_late_worker_of_the_same_execution_still_releases(self):
        """没有重新执行时，失去任务的线程仍要释放商品占用。"""
        def lost(*args, **kwargs):
            self.direct("UPDATE pricing_tasks SET version=version+1, claim_token=NULL")
            return quote("49.99")

        self.cancelled_in_queue()
        self.workflow.enqueue(self.task, source=MCP)
        self.upstream.get_item.side_effect = lost
        self.workflow.run_once()
        self.assertEqual(self.occupied(), ("PRECHECK", 0, 1))
        self.read_recovers()
        self.advance(20)
        self.assertEqual((self.outcome()["status"], self.posts), ("CONFIRMED", 1))

    def test_pauses_only_count_the_current_execution(self):
        store = self.workflow.store
        store.policy, store.callback_enabled = self.policy, True
        self.cancelled_after_read_error()
        start = self.now = self.now + 1000
        self.read_fails(**BUSY)
        self.workflow.enqueue(self.task, source=MCP)
        self.workflow.run_once()
        self.now += 100
        # 上一次执行期间故障 900 秒，本次执行期间故障 30 秒。
        spans = [(start - 950, start - 50, "GET"), (start + 10, start + 40, "GET")]
        store.faults = SimpleNamespace(pause_history=lambda: (4, spans))
        store.reconcile_pauses(self.access.client_id, self.now)
        self.assertEqual(self.workflow.get("test-request").total_paused, 30)

    def test_isolation_time_only_counts_the_current_execution(self):
        client = self.access.client_id
        fault = lambda: self.direct(  # noqa: E731
            "INSERT INTO workflow_events (client_id, request_id, event_at, kind, status, detail) "
            "VALUES (%s, 'test-request', %s, 'FAULT', 'ISOLATED', 'OperationalError')", (client, self.now))
        self.workflow.enqueue(self.task, source=MCP)
        self.direct("UPDATE pricing_tasks SET next_attempt_at=NULL")
        fault()
        self.workflow.settle_reply("test-request")
        self.now += 5000
        self.workflow.enqueue(self.task, source=MCP)
        self.assertEqual(self.direct("SELECT status FROM workflow_events WHERE kind='FAULT' ORDER BY id DESC LIMIT 1"),
                         (("RESUMED",),))
        self.direct("UPDATE pricing_tasks SET next_attempt_at=NULL")
        fault()
        self.assertEqual(self.workflow.store.isolated(client, self.now + 1, 1800), ([], []))
        self.assertEqual(len(self.workflow.store.isolated(client, self.now + 1801, 1800)[0]), 1)

    def test_operator_lists_show_reopened_task_once(self):
        admin = TaskAdmin(self.pricing, self.access, clock=lambda: self.now)
        self.cancelled_after_read_error()
        self.now += 1000
        self.effect = None
        reopened = self.now
        self.assertEqual(self.call()["code"], "PRICE_VERIFICATION_TIMEOUT")
        rows = admin.tasks("unfinished")
        self.assertEqual([(row["request_id"], row["since"]) for row in rows], [("test-request", reopened)])
        self.advance(900)
        rows = admin.tasks("unknown", older_than=0)
        self.assertEqual(rows, [])  # 满 15 分钟已释放，不再列为待核实
        self.assertEqual(len(admin.tasks("resolved")), 1)
        with tx(self.pricing.store.pool) as db:
            self.assertEqual(review_inventory(db), [])

    def test_review_still_reports_repeated_submission(self):
        """提交过的编号再次出现预查，不是重新执行，必须报告。"""
        self.assertTrue(self.call()["ok"])
        self.direct("INSERT INTO execution_events (client_id, request_id, status, result, event_at) "
                    "VALUES (%s, 'test-request', 'PRECHECK', '{}', 'x')", (self.access.client_id,))
        with tx(self.pricing.store.pool) as db:
            self.assertEqual([row[1] for row in review_inventory(db)], ["INCOMPLETE_HISTORY"])


if __name__ == "__main__":
    unittest.main()
