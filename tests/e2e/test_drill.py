"""Kafka 端到端演练。需要本机 Kafka 与 MySQL 测试容器，设置 E2E_DRILL=1 才运行。见同目录 README。"""
import json
import os
import subprocess
import time
import unittest

from drill import BROKER, Drill
from catalog import bad, normal, special


@unittest.skipUnless(os.environ.get("E2E_DRILL") == "1", "set E2E_DRILL=1 with the local broker and MySQL running")
class DrillTests(unittest.TestCase):
    def check(self, drill: Drill, **options) -> dict:
        report = drill.report(**options)
        print(f"\n[{self._testMethodName}] {json.dumps(report, ensure_ascii=False)}", flush=True)
        self.assertEqual(report["problems"], [])
        return report

    def resolve_unknown(self, drill: Drill, limit: int) -> None:
        """中断时正在提交的任务以 UNKNOWN 转人工；价格其实已生效，人工回查一次即可确认并释放商品。"""
        unknown = [rid for rid, saved in drill.world.saved.items() if saved["body"]["status"] == "UNKNOWN"]
        self.assertLessEqual(len(unknown), limit)
        posts = len(drill.world.posts)
        for request_id in unknown:
            code, output = drill.admin("recheck", request_id, "--operator", "drill-ops")
            self.assertEqual((code, json.loads(output)["status"]), (0, "CONFIRMED"), output)
        self.assertEqual(drill.query("SELECT COUNT(*) FROM executions WHERE occupied=1")[0][0], 0)
        self.assertEqual(len(drill.world.posts), posts, "人工回查不得改价")

    def test_mixed_batch(self):
        """各种结论、边界、重复与坏消息同批到达，逐条核对结论、提交次数、回传、死信和异常通知。"""
        items = special() + normal(12)
        with Drill(items, bad(items[0])) as drill:
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            drill.publish()
            drill.wait(drill.settled, 150, "all results")
            self.check(drill)
            self.assertEqual(drill.admin("health")[0], 0)
            self.assertIn("STUCK-1", drill.admin("list", "unknown")[1])
            self.assertEqual(drill.service.exits, [])

    def test_crash_and_restart(self):
        """在最不利的时刻强制结束进程：POST 已到达刊登系统但没收到应答；平台已保存结果但没记回执。"""
        items = normal(24, "CRASH")
        with Drill(items) as drill:
            drill.world.hook("POST_RECEIVED", 3, drill.service.kill)
            drill.world.hook("RESULT_SAVED", 5, drill.service.kill)
            drill.world.hook("POST_RECEIVED", 14, drill.service.kill)
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            drill.publish()
            drill.wait(drill.settled, 240, "all results after restarts")
            report = self.check(drill, restarts=True)
            self.assertEqual(len(report["exits"]), 3)
            self.resolve_unknown(drill, 10)

    def test_database_outage(self):
        """数据库断开 15 秒：服务失去实例锁后退出，恢复后由守护拉起并接着处理，不重复改价。"""
        items = normal(24, "DBOUT")
        with Drill(items, through_proxy=True) as drill:
            drill.world.hook("POST_RECEIVED", 6, drill.proxy.cut)
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            drill.publish()
            drill.wait(lambda: drill.service.exits, 30, "the service to stop after losing its lock")
            stopped = len(drill.world.posts)
            time.sleep(15)
            self.assertEqual(len(drill.world.posts), stopped, "数据库不可用期间不得改价")
            drill.proxy.restore()
            drill.wait(drill.settled, 240, "all results after the outage")
            report = self.check(drill, restarts=True)
            self.assertEqual(report["exits"][0], 75)
            self.assertLessEqual(set(report["exits"][1:]), {3})
            self.resolve_unknown(drill, 10)

    def test_broker_outage(self):
        """Kafka 停顿 25 秒：已入队任务照常处理，恢复后继续消费，不漏不重。会暂停整个 Broker，单独运行。"""
        container, = subprocess.check_output(
            ["docker", "ps", "-q", "--filter", "publish=" + BROKER.rsplit(":", 1)[1]], text=True).split()
        items = normal(30, "BROKER")
        with Drill(items) as drill:
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            drill.publish(items[:10])
            drill.wait(lambda: len(drill.world.posts) >= 3, 30, "the first posts")
            subprocess.check_call(["docker", "pause", container], stdout=subprocess.DEVNULL)
            try:
                drill.wait(lambda: len(drill.world.saved) == 10, 60, "queued tasks to finish without Kafka")
                time.sleep(10)
            finally:
                subprocess.check_call(["docker", "unpause", container], stdout=subprocess.DEVNULL)
            started = drill.started
            drill.publish(items[10:])
            drill.started = started
            drill.wait(drill.settled, 180, "all results after the broker returns")
            self.assertEqual(self.check(drill)["exits"], [])

    def test_bulk(self):
        """整批经 Kafka 下发，默认 500 条，提交阶段不超过 300 秒。"""
        count = int(os.environ.get("E2E_BULK", "500"))
        with Drill(normal(count)) as drill:
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            drill.publish()
            drill.wait(drill.settled, 60 + count * 1.2, "all results")
            report = self.check(drill)
            self.assertEqual(report["statuses"], {"CONFIRMED": count})
            self.assertLessEqual(report["submitted_by"], 300 * max(1, count / 500))

    def test_receiver_outage_and_manual_resend(self):
        """平台接收端停机：改价照常进行，回传进入保护；恢复后自动续传，重试耗尽的由运维补发。"""
        items = normal(16, "RECV")
        with Drill(items) as drill:
            drill.world.results_down.set()
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            drill.publish()
            drill.wait(lambda: len(drill.world.posts) == 16, 60, "price posts to continue")
            time.sleep(10)
            drill.world.results_down.clear()
            pending = "SELECT COUNT(*) FROM pricing_tasks WHERE delivery_status NOT IN ('DELIVERED','FAILED')"
            drill.wait(lambda: drill.query(pending)[0][0] == 0, 200, "automatic deliveries")
            failed = [r[0] for r in drill.query("SELECT request_id FROM pricing_tasks WHERE delivery_status='FAILED'")]
            for request_id in failed:
                self.assertEqual(drill.admin("resend", request_id, "--operator", "drill-ops")[0], 0)
            drill.wait(drill.settled, 60, "manual resends")
            report = self.check(drill)
            self.assertGreaterEqual(report["refused_deliveries"], 5)
            self.assertEqual(report["exits"], [])
            print("manually resent:", len(failed))

    def test_pause_cancel_and_resume(self):
        """人工暂停后不再改价，取消的任务回传 CANCELLED，恢复后其余任务继续。"""
        items = normal(10, "PAUSE")
        for item in items[:3]:
            item.status, item.code, item.posts = "CANCELLED", "CANCELLED_BEFORE_SUBMISSION", 0
        with Drill(items) as drill:
            drill.service.start()
            drill.wait(drill.ready, 60, "readiness")
            self.assertEqual(drill.admin("pause", "--operator", "drill-ops")[0], 0)
            drill.publish()
            drill.wait(lambda: drill.kafka()["lag"] == 0, 60, "consumption while paused")
            time.sleep(3)
            self.assertEqual(drill.world.posts, [])
            code, output = drill.admin("cancel", *(i.request_id for i in items[:3]), "--operator", "drill-ops",
                                       "--reason", "演练撤回")
            self.assertEqual(code, 0, output)
            drill.wait(lambda: len(drill.world.saved) == 3, 30, "cancelled results")
            self.assertEqual(drill.world.posts, [])
            self.assertEqual(drill.admin("resume", "--operator", "drill-ops")[0], 0)
            drill.wait(drill.settled, 90, "remaining results")
            self.check(drill)


if __name__ == "__main__":
    unittest.main()
