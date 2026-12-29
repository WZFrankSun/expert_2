"""T16 load benchmark on the real workflow, real clock, a temporary MySQL test database and simulated services.

The 500-task benchmark takes several minutes. Gradients (1000 tasks x concurrency 1/5/10/20) run only
with LOAD_GRADIENTS=1. Set LOAD_REPORT_DIR to keep sanitized per-task JSON reports.
"""

import json
import os
import time
import unittest
from copy import deepcopy
from pathlib import Path

from simulated_services import TARGET_PRICE, check, max_in_window, run_batch


def _save(name: str, report: dict) -> None:
    directory = os.environ.get("LOAD_REPORT_DIR")
    if directory:
        path = Path(directory)
        path.mkdir(parents=True, exist_ok=True)
        (path / f"{name}.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    summary = {k: v for k, v in report.items() if k != "records"}
    print(f"\n[{name}] {json.dumps(summary, ensure_ascii=False)}")


def _good_record(i: int) -> dict:
    return dict(request_id=f"R{i}", posts=1, t0=10.0, submit_end=10.0, verify_starts=[15.0],
                verify_prices=[TARGET_PRICE], status="CONFIRMED", delivery_status="DELIVERED",
                deliveries=1, delivered_at=16.0)


def _good_report() -> dict:
    return dict(count=2, concurrency=10, records=[_good_record(0), _good_record(1)], submitted_by=10.0,
                delivered_by=16.0, peak_concurrency=3, rate_peaks={"GET": 5, "POST": 2, "RESULT": 5})


class ReportControlTests(unittest.TestCase):
    """Negative controls: the checker must reject each defect before any real batch is trusted."""

    def test_clean_report_passes(self):
        self.assertEqual(check(_good_report()), [])

    def test_each_defect_is_rejected(self):
        cases = {
            "lost": lambda r: r["records"][0].update(deliveries=0, delivered_at=None),
            "delivered 2 times": lambda r: r["records"][0].update(deliveries=2),
            "2 price posts": lambda r: r["records"][0].update(posts=2),
            "status UNKNOWN": lambda r: r["records"][0].update(status="UNKNOWN"),
            "0 verifications": lambda r: r["records"][0].update(verify_starts=[], verify_prices=[]),
            "4 verifications": lambda r: r["records"][0].update(verify_starts=[15, 20, 30, 40],
                                                                verify_prices=["49.99"] * 3 + [TARGET_PRICE]),
            "outside 60s window": lambda r: r["records"][0].update(verify_starts=[15, 71],
                                                                   verify_prices=["49.99", TARGET_PRICE]),
            "continued after confirmation": lambda r: r["records"][0].update(
                verify_starts=[15, 20], verify_prices=[TARGET_PRICE, TARGET_PRICE]),
            "submissions finished": lambda r: r.update(submitted_by=301),
            "deliveries finished": lambda r: r.update(delivered_by=601),
            "peak concurrency": lambda r: r.update(peak_concurrency=11),
            "GET 6/s": lambda r: r["rate_peaks"].update(GET=6),
            "POST 3/s": lambda r: r["rate_peaks"].update(POST=3),
            "RESULT 6/s": lambda r: r["rate_peaks"].update(RESULT=6),
        }
        for expected, damage in cases.items():
            report = deepcopy(_good_report())
            damage(report)
            with self.subTest(expected):
                problems = check(report)
                self.assertTrue(any(expected in p for p in problems), problems)

    def test_window_counts_half_open_seconds(self):
        self.assertEqual(max_in_window([0, 0.2, 0.4, 0.6, 0.8, 1.0]), 5)
        self.assertEqual(max_in_window([0, 0.1, 0.2, 0.3, 0.4, 0.5]), 6)  # Forged burst.


class LoadTests(unittest.TestCase):
    def assertPasses(self, report, **limits):
        problems = check(report, **limits)
        self.assertEqual(problems[:20], [], f"{len(problems)} problems")

    def test_500_default(self):
        report = run_batch(500, 10)
        _save("load-500-c10", report)
        self.assertEqual((report["confirmed"], report["price_posts"]), (500, 500))
        self.assertEqual((report["lost"], report["duplicates"]), (0, 0))
        self.assertPasses(report)

    def test_mixed_with_mcp(self):
        # MCP requests queue behind the batch and must be submitted within their 50 second wait, so the batch is small.
        report = run_batch(30, 10, mcp=10)
        _save("load-30-c10-mcp10", report)
        # Every MCP request is sent twice: answered with the verified result, then replayed without another post.
        self.assertEqual([(r["ok"], r["code"]) for r in report["mcp_results"]], [(True, "PRICE_UPDATE_CONFIRMED")] * 20)
        self.assertEqual((len(report["records"]), report["price_posts"]), (40, 40))
        self.assertEqual((report["confirmed"], report["lost"], report["duplicates"]), (40, 0, 0))
        self.assertPasses(report, submit_limit=None, deliver_limit=None)

    @unittest.skipUnless(os.environ.get("LOAD_GRADIENTS") == "1", "set LOAD_GRADIENTS=1 (about 45 minutes)")
    def test_1000_gradients(self):
        for concurrency in (1, 5, 10, 20):
            with self.subTest(concurrency=concurrency):
                started = time.monotonic()
                report = run_batch(1000, concurrency, timeout=3600)
                report["wall_seconds"] = round(time.monotonic() - started, 1)
                _save(f"load-1000-c{concurrency}", report)
                self.assertEqual((report["lost"], report["duplicates"], report["price_posts"]), (0, 0, 1000))
                self.assertPasses(report, submit_limit=None, deliver_limit=None)
