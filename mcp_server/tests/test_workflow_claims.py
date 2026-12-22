import pymysql
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from unittest.mock import patch

from pricing.workflow_store import WorkflowStore
from pricing.db.tx import tx
from test_workflow import WorkflowCase


class ClaimTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.store = self.workflow.store
        self.owner = self.access.client_id
        self.workflow.enqueue(self.task)

    def claim(self, kind="PRECHECK", now=100):
        return self.store.claim_due(self.owner, now, kind)

    def test_one_claim_across_connections(self):
        barrier = Barrier(20)

        def compete(_):
            barrier.wait(timeout=10)
            return self.claim()

        with ThreadPoolExecutor(20) as pool:
            winners = list(filter(bool, pool.map(compete, range(20))))
        self.assertEqual(len(winners), 1)
        first = winners[0]
        self.assertFalse(self.workflow.enqueue(self.task).newly_enqueued)
        self.assertIsNone(self.claim(now=10000))
        self.assertFalse(self.store.save_claim(first, replace(first.state, client_id="other")))
        self.assertFalse(self.store.save_claim(replace(first, token="wrong"), first.state))
        self.assertFalse(self.store.save_claim(replace(first, kind="VERIFY"), first.state))
        self.assertTrue(self.store.save_claim(first, replace(first.state, next_attempt_at=101)))
        second = self.claim(now=101)
        self.assertNotEqual(first.token, second.token)
        self.assertFalse(self.store.save_claim(first, first.state))
        self.assertFalse(self.store.save(first.state))
        self.assertTrue(self.store.save_claim(second, second.state))

    def test_independent_tasks_and_stages(self):
        self.assertIsNone(self.store.claim_due("other", 100, "PRECHECK"))
        self.assertIsNone(self.claim("VERIFY"))
        self.workflow.enqueue(replace(self.task, request_id="z", seller_sku="second"))
        first, second = self.claim(), self.claim()
        self.assertEqual(first.state.task.request_id, self.task.request_id)
        self.assertEqual(second.state.task.request_id, "z")
        self.assertTrue(self.store.save_claim(first, replace(first.state, verification_deadline=160)))
        self.assertIsNone(self.claim())
        verify = self.claim("VERIFY")
        self.assertEqual(verify.kind, "VERIFY")
        self.assertTrue(self.store.save_claim(verify, replace(verify.state,
                        outcome={"request_id": self.task.request_id}, delivery_status="PENDING")))
        self.assertEqual(self.claim("DELIVERY").kind, "DELIVERY")

    def test_restart_invalidates_old_claim_and_preserves_receipt(self):
        self.run_step()
        lease = self.claim("VERIFY", 102)
        self.assertIsNone(WorkflowStore(self.pool).claim_due(self.owner, 102, "VERIFY"))
        self.restart()
        self.assertFalse(self.store.save_claim(lease, lease.state))
        self.run_step(2)
        self.upstream.modify_price.assert_called_once()
        self.assertEqual(self.workflow.get(self.task.request_id).verification_attempts, 1)

    def test_legacy_and_external_update(self):
        # 原用例还会把表改成缺少 version/claim_token 的“旧结构”再领取；MySQL 版本表结构由 V001 脚本固定并在启动时校验，
        # 旧结构兼容不再适用，这里只保留“外部更新使既有租约失效”的核心断言。
        lease = self.claim()
        self.assertEqual(lease.state.task, self.task)
        self.direct("UPDATE pricing_tasks SET next_attempt_at=150")
        self.assertFalse(self.store.save_claim(lease, lease.state))
        self.assertIsNone(self.claim())
        self.assertIsNotNone(self.claim(now=150))

    def test_failed_fault_journal_releases_claim_after_storage_recovers(self):
        with patch.object(self.store, "save", side_effect=pymysql.err.OperationalError()), \
                patch.object(self.store, "fault", side_effect=pymysql.err.OperationalError()):
            with self.assertRaises(pymysql.err.OperationalError):
                self.workflow.run_once()
        self.workflow.run_once()
        self.now += 3
        self.assertTrue(self.workflow.run_once())
        self.upstream.modify_price.assert_called_once()

    def test_replay_does_not_expose_claim_to_other_writers(self):
        lease = self.claim()
        duplicate = self.workflow.enqueue(self.task)
        self.assertFalse(duplicate.newly_enqueued)
        self.assertFalse(self.store.save(duplicate))
        self.assertFalse(self.store.save(self.workflow.get(self.task.request_id)))
        self.assertTrue(self.store.save_claim(lease, lease.state))

    def test_lock_contention_never_marks_task_failed(self):
        # 另一个连接持有任务行锁时，领取（SKIP LOCKED）直接跳过该行：既不报错也不把任务标记失败。
        with tx(self.pool) as holder:
            holder.execute("SELECT request_id FROM pricing_tasks FOR UPDATE")
            self.assertIsNone(self.claim())
        self.assertIsNone(self.claim().state.outcome)
        self.upstream.modify_price.assert_not_called()
