"""D5：流程中任意一次 COMMIT 丢失响应，都不得重复改价、不得在 SUBMITTING 未落库时提交，也不得让任务永久卡住。"""
from dataclasses import asdict, replace

from test_workflow import WorkflowCase, quote  # 先导入：把 tests/support 加入路径
from commit_faults import CommitPlan, FlakyConnection
from pricing.db.errors import DB_ERRORS
from pricing.db.pool import Pool, open_connection
from pricing.dispatch import Dispatcher


class FaultFlowCase(WorkflowCase):
    """在可注入故障的连接上反复重建服务，并检查不重复改价等不变量。"""

    def setUp(self):
        super().setUp()
        self.base_dir = self.local_dir

    def tearDown(self):
        self.pool.close()
        super().tearDown()

    def begin(self, connect):
        """清空数据库和本地故障日志，并用给定的建连方式重建服务。"""
        self.reset_data()
        self.pool.close()
        self.rounds = getattr(self, "rounds", 0) + 1
        self.local_dir = self.base_dir / f"round-{self.rounds}"
        self.now = 100.0
        self.pool = Pool(connect, self.pool_size)
        self.posts = []
        self.upstream.get_item.side_effect = lambda *a, **k: quote("42.99" if self.posts else "49.99")
        self.upstream.modify_price.side_effect = self.accept
        self.receiver.reset_mock()
        self.restart()

    def accept(self, *_):
        self.posts.append(self.direct("SELECT status, occupied FROM executions"))
        return {"status": "ACCEPTED", "submissionId": "s1"}

    def drive(self, steps=90, on_step=lambda step: None):
        """模拟常驻循环：数据库异常时等待后继续；返回最终任务状态。on_step 在每一轮开始前调用。"""
        policy = replace(self.policy, concurrency=1, get_rps=1000, post_rps=1000, result_rps=1000,
                         fault_probe_interval=1, fault_recovery_successes=1)
        self.workflow._policy = policy
        dispatcher = Dispatcher(self.workflow)
        try:
            for step in range(steps):
                on_step(step)
                try:
                    dispatcher.tick(self.now)
                    dispatcher.drain()
                    state = self.workflow.get(self.task.request_id)
                    if state is not None and state.delivery_status == "DELIVERED":
                        return state
                except DB_ERRORS:
                    pass
                self.now += 1
        finally:
            dispatcher.close()
        return self.workflow.get(self.task.request_id)

    def enqueue(self):
        """与 Kafka 入口一致：入队结果不确定时重投同一条消息。"""
        for attempt in range(2):
            try:
                return self.workflow.enqueue(self.task)
            except DB_ERRORS:
                if attempt:
                    raise

    def check(self, state):
        self.assertLessEqual(len(self.posts), 1, "重复改价")
        for rows in self.posts:
            self.assertEqual(rows, (("SUBMITTING", 1),), "SUBMITTING 未确认落库就提交")
        self.assertIsNotNone(state)
        self.assertIsNotNone(state.outcome, "任务没有得出结论，永久卡住")
        self.assertEqual(state.outcome["status"], "CONFIRMED" if self.posts else "FAILED")
        self.assertEqual(state.delivery_status, "DELIVERED")
        (status, occupied, retry), = self.direct("SELECT status, occupied, retry_precheck FROM executions")
        self.assertEqual((status, occupied, retry), (state.outcome["status"], 0, 0))
        (consumption, pending), = self.direct("SELECT consumption, pending FROM approval_executions")
        self.assertEqual((consumption, pending), ("CONSUMED" if self.posts else "AVAILABLE", 0))


class CommitUncertainTests(FaultFlowCase):
    def flaky(self, plan):
        self.begin(lambda: FlakyConnection(open_connection(self.params()), plan))

    def sweep(self, scenario, required):
        """先空跑一次统计各方法的提交次数，再逐个注入“已提交但丢响应”和“未提交”。"""
        plan = CommitPlan()
        self.flaky(plan)
        plan.counts.clear()  # 启动恢复自身的提交失败会让服务启动失败，不属于本用例
        scenario()
        self.assertLessEqual(required, set(plan.counts))
        for where, count in sorted(plan.counts.items()):
            for nth in range(1, min(count, 4) + 1):
                for applied in (True, False):
                    plan = CommitPlan(where, nth, applied=applied)
                    self.flaky(plan)
                    with self.subTest(commit=where, nth=nth, applied=applied):
                        scenario()

    def test_workflow_survives_any_lost_commit(self):
        def scenario():
            self.enqueue()
            self.check(self.drive())
        self.sweep(scenario, {"enqueue", "_claim_due", "_claim", "put_result", "start_ready", "begin_verify",
                              "save_observation", "save"})

    def test_lost_reply_after_saving_precheck_still_updates_price(self):
        """预查已存下、只是没收到确认：重新预查后照常改价，不能报内部错误。"""
        self.flaky(CommitPlan("put_result", 1, applied=True))
        self.enqueue()
        state = self.drive()
        self.check(state)
        self.assertEqual((state.outcome["status"], len(self.posts)), ("CONFIRMED", 1))

    def test_direct_update_survives_any_lost_commit(self):
        """MCP 直接调用：调用方遇错用原请求编号重试，最多提交一次，并总能得到明确状态。"""
        def scenario():
            result = None
            for _ in range(6):
                try:
                    result = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
                except DB_ERRORS:
                    continue
                if result["data"].get("execution_status") in {"SUBMITTED", "FAILED"}:
                    break
            self.assertLessEqual(len(self.posts), 1, "重复改价")
            for rows in self.posts:
                self.assertEqual(rows, (("SUBMITTING", 1),))
            self.assertEqual(result["data"]["execution_status"], "SUBMITTED" if self.posts else "FAILED")
        self.sweep(scenario, {"_claim", "put_result"})
