"""数据库异常分类、故障后恢复、请求编号长度、失锁后禁止提交，以及暂停与提交的并发。"""
from dataclasses import asdict, replace
from threading import Event, Thread
from unittest.mock import patch

import anyio
import pymysql

from test_workflow import WorkflowCase, quote
from pricing.control_store import ControlStore, SubmissionGuard
from pricing.db.errors import CommitUncertain, DatabaseUnavailable, PoolTimeout
from pricing.db.pool import AdvisoryLockTimeout
from pricing.db.tx import tx
from pricing.dispatch import Dispatcher
from pricing.workflow import WorkflowStopped

OUTAGES = (
    pymysql.err.OperationalError(2013, "Lost connection"), pymysql.err.InterfaceError(0, ""),
    DatabaseUnavailable("refused"), CommitUncertain("lost"),
)
CONTENTION = (
    AdvisoryLockTimeout("busy"), PoolTimeout("busy"),
    pymysql.err.OperationalError(1205, "Lock wait timeout exceeded"), pymysql.err.OperationalError(1213, "Deadlock found"),
)
PERMANENT = (
    pymysql.err.OperationalError(3819, "Check constraint is violated"), pymysql.err.OperationalError(1054, "Unknown column"),
    pymysql.err.DataError(1406, "Data too long"), pymysql.err.IntegrityError(1048, "Column cannot be null"),
)


class RequestIdLengthTests(WorkflowCase):
    def test_longest_request_id_runs_to_the_end(self):
        """协议允许 128 个字符；中文等多字节字符同样按字符数计算。"""
        for request_id in ("R" * 53, "R" * 128, "单" * 128):
            with self.subTest(length=len(request_id), head=request_id[0]):
                self.reset_data()
                self.upstream.get_item.return_value = quote("49.99")
                self.task = replace(self.task, request_id=request_id)
                self.assertTrue(self.workflow.enqueue(self.task).newly_enqueued)
                self.assertFalse(self.workflow.enqueue(self.task).newly_enqueued)
                self.run_step()
                self.upstream.get_item.return_value = quote("42.99")
                self.assertEqual(self.run_step(2).outcome["status"], "CONFIRMED")

    def test_long_ids_with_the_same_prefix_do_not_share_a_lock(self):
        first, second = "R" * 127 + "1", "R" * 127 + "2"
        with tx(self.pool, request_lock=first):
            with patch("pricing.db.pool.ADVISORY_TIMEOUT", 0), tx(self.pool, request_lock=second):
                pass


class AcceptAvailabilityTests(WorkflowCase):
    """后台已停止时不能回复“已接收”，否则请求没人处理，平台也等不到结果。"""

    def accept(self, **changes):
        return self.workflow.accept(asdict(self.task) | changes)

    def assert_refused(self):
        with self.assertRaises(WorkflowStopped):
            self.accept()
        self.assertIsNone(self.workflow.get(self.task.request_id))
        self.assertEqual(self.accept(shop="unknown")["code"], "UNSUPPORTED_SHOP")  # 参数错误仍直接返回

    def test_accepts_before_the_background_starts(self):
        self.assertTrue(self.accept().newly_enqueued)

    def test_refuses_after_the_background_stopped(self):
        with patch.object(self.workflow, "_poll", side_effect=pymysql.err.DataError(1406, "Data too long")), \
                self.assertLogs("pricing.workflow", "CRITICAL"):
            anyio.run(self.workflow.run)
        self.assert_refused()

    def test_refuses_while_the_fault_journal_is_unusable(self):
        dispatcher = Dispatcher(self.workflow)
        self.addCleanup(dispatcher.close)
        self.assertTrue(self.accept(request_id="before", approval_id="approval-0").newly_enqueued)
        with self.assertLogs("pricing.fault_store", "CRITICAL"):
            dispatcher.faults.store.stop()
        self.assert_refused()


class RecoveryTests(WorkflowCase):
    def isolate(self, error):
        """让任务连续遇到同一种异常，直到被隔离；返回实际执行的次数。"""
        self.workflow.enqueue(self.task)
        with patch.object(self.workflow, "_submit", side_effect=error) as submit:
            for delay in (0, 2, 5, 10):
                self.now += delay
                self.workflow.run_once()
        self.assertIsNone(self.workflow.get(self.task.request_id).next_attempt_at)
        return submit.call_count

    def finish(self):
        """数据库恢复后最多等一个恢复周期，任务应自动继续并只提交一次。"""
        self.now += 31
        self.workflow.run_once()
        self.upstream.get_item.return_value = quote("42.99")
        for _ in range(3):
            self.now += 2
            self.workflow.run_once()

    def test_recoverable_errors_resume_without_manual_work(self):
        for error in OUTAGES + CONTENTION:
            with self.subTest(error=repr(error)):
                self.reset_data()
                self.upstream.reset_mock()
                self.upstream.get_item.return_value = quote("49.99")
                self.restart()
                self.assertEqual(self.isolate(error), 4)
                self.finish()
                self.assertEqual(self.workflow.get(self.task.request_id).outcome["status"], "CONFIRMED")
                self.upstream.modify_price.assert_called_once()

    def test_permanent_errors_are_reported_without_retry(self):
        for error in PERMANENT:
            with self.subTest(error=repr(error)):
                self.reset_data()
                self.restart()
                self.assertEqual(self.isolate(error), 1, "不可重试的异常不应反复执行")
                self.finish()
                outcome = self.workflow.get(self.task.request_id).outcome
                self.assertEqual((outcome["status"], outcome["code"]), ("FAILED", "INTERNAL_ERROR"))
        self.upstream.modify_price.assert_not_called()

    def test_permanent_error_while_concluding_does_not_stop_other_tasks(self):
        """某条隔离任务的结论写不进数据库时，只告警一次，后台继续处理其他任务。"""
        self.isolate(ValueError("bug"))
        self.workflow.enqueue(replace(self.task, request_id="good", seller_sku="OTHER", approval_id="approval-2"))
        self.now += 31
        with patch.object(self.workflow, "_conclude", side_effect=pymysql.err.DataError(1406, "Data too long")), \
                self.assertLogs("pricing.workflow", "CRITICAL") as logs:
            for _ in range(3):
                self.workflow.run_once()
                self.now += 31
        self.assertEqual(len(logs.output), 1)
        self.assertIn(self.task.request_id, logs.output[0])
        self.assertIsNotNone(self.workflow.get("good").submission_t0)

    def test_outage_while_concluding_is_left_to_the_database_recovery(self):
        self.isolate(ValueError("bug"))
        self.now += 31
        with patch.object(self.workflow, "_conclude", side_effect=DatabaseUnavailable("refused")), \
                self.assertRaises(DatabaseUnavailable):
            self.workflow.run_once()

    def test_recoverable_errors_are_reported_after_the_pause_limit(self):
        """可恢复错误一直不好：首次隔离后 30 分钟内持续自动恢复，之后报失败并释放商品。"""
        self.isolate(PoolTimeout("busy"))
        first = self.now
        with patch.object(self.workflow, "_submit", side_effect=PoolTimeout("busy")) as submit:
            while self.now < first + 1799:
                self.now = min(self.now + 10, first + 1799)
                self.workflow.run_once()
                self.assertIsNone(self.workflow.get(self.task.request_id).outcome)
            self.assertGreater(submit.call_count, 100)
            for _ in range(6):
                self.now += 10
                self.workflow.run_once()
        outcome = self.workflow.get(self.task.request_id).outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("FAILED", "INTERNAL_ERROR"))
        self.assertIsNone(self.pricing.store.listing_hold(self.task.normalized()[1], self.now, 60))
        self.upstream.modify_price.assert_not_called()

    def test_downtime_does_not_replace_recovery_with_a_failure(self):
        """隔离后停机超过 30 分钟：重启后先恢复执行一次，不直接报失败。"""
        self.isolate(PoolTimeout("busy"))
        self.now += 7200
        self.restart()
        self.finish()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_confirmed_execution_wins_over_the_internal_error(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        self.now += 2
        with patch.object(self.pricing, "observe", side_effect=ValueError("bug")):
            self.workflow.run_once()
        self.upstream.get_item.return_value = quote("42.99")
        self.pricing.get_price(self.access, shop=self.task.shop, seller_sku=self.task.seller_sku,
                               marketplace=self.task.marketplace, request_id=self.task.request_id)
        self.now += 31
        self.workflow.run_once()
        outcome = self.workflow.get(self.task.request_id).outcome
        self.assertEqual((outcome["status"], outcome["code"]), ("CONFIRMED", "PRICE_UPDATE_CONFIRMED"))
        self.upstream.modify_price.assert_called_once()

    def test_contention_does_not_pause_the_whole_service(self):
        """锁等待、死锁和连接池排队只影响当前任务；真正的断连才触发数据库熔断。"""
        base = self.local_dir
        for errors, closed in ((CONTENTION, True), (OUTAGES, False)):
            for error in errors:
                with self.subTest(error=repr(error)):
                    self.reset_data()
                    self.local_dir = base / f"case-{id(error)}"
                    self.restart()
                    self.workflow.enqueue(self.task)
                    dispatcher = Dispatcher(self.workflow)
                    try:
                        with patch.object(self.workflow, "_submit", side_effect=error):
                            dispatcher.tick(self.now)
                            dispatcher.drain()
                        self.assertEqual(dispatcher.faults.allow("DB", self.now), closed)
                        with patch.object(self.workflow.store, "due_heads", side_effect=error):
                            with self.assertRaises(type(error)):
                                if not closed:
                                    raise error
                                dispatcher.tick(self.now)
                        self.assertEqual(dispatcher.faults.allow("DB", self.now), closed)
                    finally:
                        dispatcher.close()

    def test_request_lock_timeout_is_retried(self):
        """真实命名锁被占用：本次放弃并稍后重试，不隔离、不提交。"""
        from pricing.db.pool import ADVISORY_NAME
        self.workflow.enqueue(self.task)
        with self._db.connect() as holder, holder.cursor() as cur, patch("pricing.db.pool.ADVISORY_TIMEOUT", 0):
            cur.execute(f"SELECT GET_LOCK({ADVISORY_NAME}, 0)", (self.task.request_id,))
            self.assertEqual(cur.fetchone()[0], 1)
            self.workflow.run_once()
        self.upstream.modify_price.assert_not_called()
        self.assertEqual(self.workflow.get(self.task.request_id).next_attempt_at, self.now + 2)
        self.run_step(2)
        self.upstream.modify_price.assert_called_once()


class SubmissionGateTests(WorkflowCase):
    def staged(self):
        """推进到“预查完成、等待提交”，返回调度器。"""
        self.workflow._policy = replace(self.policy, concurrency=1, get_rps=1000, post_rps=1000)
        self.workflow.enqueue(self.task)
        dispatcher = Dispatcher(self.workflow)
        self.addCleanup(dispatcher.close)
        dispatcher.tick(self.now)
        dispatcher.drain()
        self.assertIsNotNone(self.workflow.get(self.task.request_id).post_epoch)
        return dispatcher

    def test_no_post_after_the_pool_closed(self):
        """失锁会先关闭连接池：SUBMITTING 即使刚落库也不再提交，由接管实例回查。"""
        real = self.pricing.store.start_ready

        def lose_lock(*args):
            preview = real(*args)
            self.pool.close()
            return preview

        dispatcher = self.staged()
        with patch.object(self.pricing.store, "start_ready", side_effect=lose_lock):
            dispatcher.tick(self.now)
            try:
                dispatcher.drain()
            except Exception:
                pass  # 连接池已关闭，故障记录写不进去属于预期
        self.upstream.modify_price.assert_not_called()
        self.pool = self.new_pool()
        self.restart()
        self.assertEqual(self.pricing.store.get("offline-platform", self.task.request_id).status, "UNKNOWN")
        for delay in (0, 2, 5, 10):
            self.now += delay
            self.workflow.run_once()
        self.upstream.modify_price.assert_not_called()

    def test_no_direct_post_after_the_pool_closed(self):
        real = self.pricing.store.put_result

        def lose_lock(*args, **kwargs):
            saved = real(*args, **kwargs)
            self.pool.close()
            return saved

        with patch.object(self.pricing.store, "put_result", side_effect=lose_lock), self.assertRaises(Exception):
            self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.upstream.modify_price.assert_not_called()

    def test_pause_waits_for_the_submission_it_raced_with(self):
        """暂停命令返回后，不会再有新的提交落库：要么提交先完成，要么提交看到暂停。"""
        allows, checked, release, paused = SubmissionGuard.allows, Event(), Event(), Event()

        def slow(guard, *args):
            allowed = allows(guard, *args)
            checked.set()
            release.wait(10)
            return allowed

        def pause():
            ControlStore(self.pool).set_paused(True, "ops")
            paused.set()

        dispatcher = self.staged()
        with patch.object(SubmissionGuard, "allows", slow):
            dispatcher.tick(self.now)
            self.assertTrue(checked.wait(5))
            thread = Thread(target=pause)
            thread.start()
            early = paused.wait(1)
            release.set()
            thread.join()
            dispatcher.drain()
        self.assertFalse(early, "提交事务未结束时暂停已返回，之后仍会产生新的提交")
        self.upstream.modify_price.assert_called_once()

    def test_submission_sees_a_finished_pause(self):
        dispatcher = self.staged()
        start = self.pricing.store.start_ready

        def paused_first(*args):
            ControlStore(self.pool).set_paused(True, "ops")
            return start(*args)

        with patch.object(self.pricing.store, "start_ready", side_effect=paused_first):
            dispatcher.tick(self.now)
            dispatcher.drain()
        self.upstream.modify_price.assert_not_called()
        self.assertEqual(self.pricing.store.get("offline-platform", self.task.request_id).status, "PRECHECK")
