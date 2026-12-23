"""D5 验收：在服务与真实 MySQL 之间断开网络，核对不重复改价、不误释放占用、不覆盖状态、不提前提交 offset。

test_commit_uncertain.py 逐个遍历流程中的每次 COMMIT，这里用真实 TCP 断连验证 12 类代表场景。
"""
import asyncio
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

sys.path[:0] = [str(Path(__file__).resolve().parents[3] / "mcp_server" / "tests")]

from test_commit_uncertain import FaultFlowCase  # noqa: E402  先导入：把 tests/support 加入路径
from fault_proxy import FaultProxy  # noqa: E402
from mq_fakes import Env, Trace, count_tasks, deliver, service_at  # noqa: E402
from test_update import quote  # noqa: E402
from pricing.control_store import SubmissionGuard  # noqa: E402
from pricing.db.errors import DatabaseUnavailable, Kind, PoolClosed, classify  # noqa: E402
from pricing.db.instance_lock import InstanceLock  # noqa: E402
from pricing.db.pool import open_connection  # noqa: E402
from pricing.operations import TaskAdmin  # noqa: E402

# 流程中三次关键写入对应的报文特征。
ENQUEUE = rb"INSERT INTO pricing_tasks"
SUBMITTING = rb"UPDATE executions SET status = 'SUBMITTING'"
RECEIPT = rb"UPDATE executions SET status = 'SUBMITTED'"
STATE = ("SELECT status, result, occupied, retry_precheck, submission_t0 FROM executions",
         "SELECT * FROM approval_executions", "SELECT * FROM pricing_tasks",
         "SELECT COUNT(*) FROM execution_events", "SELECT COUNT(*) FROM workflow_events")


class NetworkCase(FaultFlowCase):
    def setUp(self):
        super().setUp()
        self.proxy = FaultProxy(self._cfg.host, self._cfg.port)
        self.addCleanup(self.proxy.stop)
        self.fresh()

    def proxied(self, **kw):
        return self.params(host="127.0.0.1", port=self.proxy.port, ssl_disabled=True, connect_timeout=2, **kw)

    def fresh(self, **kw):
        """清空数据并让服务只能通过代理访问数据库。"""
        params = self.proxied(**kw)
        self.begin(lambda: open_connection(params))

    def flow(self):
        self.enqueue()
        state = self.drive()
        self.check(state)
        return state

    def snapshot(self):
        return [self.direct(sql) for sql in STATE]

    def recheck(self):
        """网络或进程中断后的 UNKNOWN：占用和审批都保留，人工复核只读价格即可确认。"""
        rid = self.task.request_id
        self.assertEqual(self.direct("SELECT status, occupied FROM executions"), (("UNKNOWN", 1),))
        self.assertEqual(self.direct("SELECT consumption, pending FROM approval_executions"), (("LOCKED", 1),))
        self.assertEqual(TaskAdmin(self.pricing, self.access).recheck(rid, "ops")["status"], "CONFIRMED")
        self.assertEqual(self.direct("SELECT status, occupied FROM executions"), (("CONFIRMED", 0),))
        self.assertEqual(self.direct("SELECT consumption, pending FROM approval_executions"), (("CONSUMED", 0),))
        self.assertEqual(len(self.posts), 1)

    def takeover(self):
        """新实例接管：独立网络、独立连接池和独立本地目录，与旧实例只共用数据库。"""
        self.local_dir = self.base_dir / "takeover"
        self.pool = self.new_pool()
        self.restart()


class SingleBreakTests(NetworkCase):
    def test_idle_connections_lost_before_a_transaction(self):
        """事务前断连：池内连接已失效，借出时发现并换新，业务无感知。"""
        self.enqueue()
        self.proxy.cut()
        self.proxy.restore()
        self.check(self.drive())
        self.assertEqual(len(self.posts), 1)

    def test_break_inside_each_key_transaction(self):
        """事务中断连、COMMIT 未到达、COMMIT 已执行但响应丢失；分别落在入队、SUBMITTING 和回执三次写入。"""
        for name, statement, posts in (("enqueue", ENQUEUE, {1}), ("submitting", SUBMITTING, {0, 1}),
                                       ("receipt", RECEIPT, {1})):
            for commit, deliver_ in ((False, False), (False, True), (True, False), (True, True)):
                with self.subTest(write=name, commit=commit, applied=deliver_):
                    self.fresh()
                    self.proxy.break_at(statement, commit=commit, deliver=deliver_)
                    state = self.flow()
                    self.assertTrue(self.proxy.fired.is_set(), "断点没有触发")
                    self.assertIn(len(self.posts), posts)
                    self.assertEqual(self.direct("SELECT COUNT(*) FROM pricing_tasks"), ((1,),))
                    if name != "submitting":
                        self.assertEqual(state.outcome["status"], "CONFIRMED")


class OutageTests(NetworkCase):
    def test_receipt_cannot_be_saved_after_the_post(self):
        """POST 已发出而数据库断开：恢复后补写回执并正常回查，不再次提交。"""
        accept = self.accept

        def cut_after_post(*args):
            receipt = accept(*args)
            self.proxy.cut()
            return receipt

        self.upstream.modify_price.side_effect = cut_after_post
        self.enqueue()
        state = self.drive(on_step=lambda step: self.proxy.restore() if step == 8 else None)
        self.assertEqual(len(self.posts), 1)
        self.assertIsNotNone(state.outcome)
        if state.outcome["status"] == "UNKNOWN":
            self.recheck()
        else:
            self.check(state)

    def test_restart_during_the_outage(self):
        """POST 后数据库断开且进程丢失：故障期间无法启动，恢复后启动转为 UNKNOWN，不再次提交。"""
        accept = self.accept

        def cut_after_post(*args):
            receipt = accept(*args)
            self.proxy.cut()
            return receipt

        self.upstream.modify_price.side_effect = cut_after_post
        self.enqueue()
        with self.assertRaises(DatabaseUnavailable):
            self.drive(steps=5)
        with self.assertRaises(DatabaseUnavailable):
            self.restart()
        self.proxy.restore()
        self.restart()
        state = self.drive()
        self.assertEqual((state.outcome["status"], len(self.posts)), ("UNKNOWN", 1))
        self.recheck()

    def test_database_and_instance_lock_lost_together(self):
        """数据库断开同时失锁：关闭连接池后，即使网络恢复，旧实例也不再写入或提交。"""
        lost = threading.Event()
        old_pool = self.pool

        def on_lost():
            old_pool.close()
            lost.set()

        lock = InstanceLock(self.proxied(), "serving", check_interval=0.1, net_timeout=0.5, on_lost=on_lost)
        lock.acquire()
        self.addCleanup(lock.release)
        real = self.pricing._precheck

        def cut_after_precheck(*args, **kwargs):
            result = real(*args, **kwargs)
            self.proxy.cut()
            self.assertTrue(lost.wait(10))
            self.proxy.restore()
            return result

        self.enqueue()
        with patch.object(self.pricing, "_precheck", side_effect=cut_after_precheck), \
                self.assertRaises(PoolClosed):
            self.drive(steps=10)
        self.assertTrue(lost.is_set())
        self.assertEqual(self.posts, [])
        before = self.snapshot()
        with self.assertRaises(PoolClosed):
            self.drive(steps=5)
        self.assertEqual(self.snapshot(), before, "失锁实例仍在写库")
        successor = InstanceLock(self.params(), "serving")
        successor.acquire()
        self.addCleanup(successor.release)
        self.takeover()
        self.check(self.drive())
        self.assertEqual(len(self.posts), 1)


class LateWriterTests(NetworkCase):
    def stuck(self, method, answer):
        """让旧实例的一次外部请求停住，返回 (已到达, 放行)。"""
        reached, release = threading.Event(), threading.Event()

        def wait(*args, **kwargs):
            reached.set()
            release.wait(30)
            return answer(*args)

        getattr(self.upstream, method).side_effect = wait
        self.addCleanup(release.set)
        return reached, release

    def late(self, method, answer, before=lambda: None):
        """旧线程停在外部请求中，新实例接管并完成任务，然后旧线程带着旧结果返回。"""
        reached, release = self.stuck(method, answer)
        errors = []

        def old_worker():
            try:
                self.old.run_once()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        self.old = self.workflow
        thread = threading.Thread(target=old_worker)
        thread.start()
        self.assertTrue(reached.wait(10))
        before()
        self.takeover()
        self.upstream.get_item.side_effect = lambda *a, **k: quote("42.99")
        state = self.drive()
        settled = self.snapshot()
        release.set()
        thread.join(30)
        self.assertFalse(thread.is_alive())
        return state, settled

    def test_late_receipt_does_not_overwrite_the_successor(self):
        self.enqueue()
        state, settled = self.late("modify_price", self.accept)
        self.assertEqual((state.outcome["status"], len(self.posts)), ("UNKNOWN", 1))
        self.assertEqual(self.snapshot(), settled, "旧线程的迟到回执改动了接管后的状态")
        self.recheck()

    def test_late_verification_does_not_overwrite_the_successor(self):
        self.enqueue()
        self.workflow.run_once()
        self.assertEqual(len(self.posts), 1)
        self.now += 2
        state, settled = self.late("get_item", lambda *_: quote("49.99"))
        self.assertEqual(state.outcome["status"], "CONFIRMED")
        self.assertEqual(self.snapshot(), settled, "旧线程的迟到回查改动了接管后的状态")
        self.check(self.workflow.get(self.task.request_id))


class ContentionTests(NetworkCase):
    def watch(self):
        """记录工作线程遇到的数据库错误类型，确认故障确实发生。"""
        kinds, record = [], self.workflow._record_fault

        def wrapped(request_id, exc, *args):
            kinds.append(classify(exc))
            return record(request_id, exc, *args)

        self.enterContext(patch.object(self.workflow, "_record_fault", side_effect=wrapped))
        return kinds

    def test_lock_wait_timeout_is_retried_without_a_second_post(self):
        """行锁被占超过等待上限：分别落在提交前和回执保存时，都不会重复提交或误释放占用。"""
        for stage, method in (("before_post", "get_item"), ("receipt", "modify_price")):
            with self.subTest(stage=stage):
                self.fresh(lock_wait_timeout=1)
                kinds = self.watch()
                save, failures = self.pricing.store.put_result, []

                def put(*args, **kwargs):
                    try:
                        return save(*args, **kwargs)
                    except Exception as exc:
                        failures.append(classify(exc))
                        raise

                holder = self._db.connect()
                self.addCleanup(holder.close)
                mock = getattr(self.upstream, method)
                real, locked = mock.side_effect, []

                def lock_row(*args, **kwargs):
                    answer = real(*args, **kwargs)
                    if not locked:
                        locked.append(1)
                        with holder.cursor() as cur:
                            cur.execute("SELECT 1 FROM executions FOR UPDATE")
                        threading.Timer(3.5, holder.rollback).start()  # InnoDB 约每秒检查一次超时，留足余量
                    return answer

                mock.side_effect = lock_row
                with patch.object(self.pricing.store, "put_result", side_effect=put):
                    state = self.flow()
                self.assertIn(Kind.LOCK_TIMEOUT, failures + kinds)
                self.assertEqual((state.outcome["status"], len(self.posts)), ("CONFIRMED", 1))

    def test_deadlock_during_submission_is_retried(self):
        """提交事务与外部事务真实死锁并被选为牺牲者：回滚后重试，只提交一次。"""
        kinds, armed, holding = self.watch(), threading.Event(), threading.Event()
        start = self.pricing.store.start_ready
        allows, other = SubmissionGuard.allows, self._db.connect()
        self.addCleanup(other.close)
        self.enqueue()

        def rival():
            with other.cursor() as cur:
                cur.execute("SELECT 1 FROM pricing_tasks FOR UPDATE")
            other.rollback()

        def submit(*args):
            armed.set()
            return start(*args)

        def cross(guard, *args):
            if armed.is_set() and not holding.is_set():
                holding.set()
                with other.cursor() as cur:
                    # 写入足够多的行，让 InnoDB 选择本服务的事务作为牺牲者。
                    cur.executemany("INSERT INTO fault_facts (source, seq, body) VALUES (%s,%s,%s)",
                                    [("rival", n, "{}") for n in range(300)])
                    cur.execute("SELECT 1 FROM executions FOR UPDATE")
                thread = threading.Thread(target=rival)
                thread.start()
                self.addCleanup(thread.join)
                threading.Event().wait(0.5)  # 等对方进入对任务行的锁等待，形成环路
            return allows(guard, *args)

        with patch.object(SubmissionGuard, "allows", cross), \
                patch.object(self.pricing.store, "start_ready", side_effect=submit):
            state = self.drive()
        self.check(state)
        self.assertIn(Kind.DEADLOCK, kinds)
        self.assertEqual((state.outcome["status"], len(self.posts)), ("CONFIRMED", 1))


class KafkaEnqueueTests(NetworkCase):
    def consume(self, trace):
        workflow = service_at(Env(self.pool, self.local_dir), trace, self.upstream)
        with ThreadPoolExecutor(2) as executor:
            asyncio.run(deliver(workflow, executor, trace, "", True, None))

    def test_offset_waits_for_a_confirmed_enqueue(self):
        """入队事务失败或结果不确定时不提交 offset；重投后只有一条任务，再提交。"""
        for commit, applied, stored in ((False, False, 0), (True, False, 0), (True, True, 1)):
            with self.subTest(commit=commit, applied=applied):
                self.fresh()
                trace = Trace()
                self.proxy.break_at(ENQUEUE, commit=commit, deliver=applied)
                self.consume(trace)
                self.assertTrue(self.proxy.fired.is_set())
                self.assertNotIn("commit", trace.events)
                self.assertEqual((trace.offset, count_tasks(self)), (0, stored))
                self.consume(trace)
                self.assertEqual((trace.offset, count_tasks(self)), (1, 1))

    def test_offset_waits_for_an_unreachable_database(self):
        trace = Trace()
        self.proxy.cut()
        self.consume(trace)
        self.assertEqual(trace.offset, 0)
        self.proxy.restore()
        self.consume(trace)
        self.assertEqual((trace.offset, count_tasks(self)), (1, 1))


if __name__ == "__main__":
    unittest.main()
