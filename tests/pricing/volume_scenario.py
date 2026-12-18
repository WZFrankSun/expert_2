"""Runs inside a disposable, network-less container. Prints one JSON line. Synthetic data only.

Phases: seed (normal stop), interrupt (abnormal exit during spool transfer), verify (fresh container,
same volume), probe (any volume: reports whether it is safe to use).
"""

import json
import os
import sys
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from pricing.control_store import ControlStore
from pricing.fault_store import FaultStore
from pricing.faults import FaultController
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeEvent, NoticeIngress, SaveReceipt

STATE = Path("/state")
JOURNAL = STATE / "journal"
DB = STATE / "db" / "pricing.sqlite3"
VOLUME_ID = os.environ["P1_VOLUME_ID"]
SOURCE = "volume-test"


class Policy:
    fault_5xx_threshold = fault_timeout_threshold = 5
    fault_probe_interval, fault_recovery_successes, fault_max_pause = 30.0, 2, 1800.0


def notice(n: int) -> NoticeEvent:
    event_id = f"v1:{SOURCE}:p1:DB:OPENED:{n}.0"
    body = json.dumps({"event_id": event_id, "request_id": None, "error_code": "DB_STORAGE_ERROR"}).encode()
    return NoticeEvent(event_id, "P1", SOURCE, "SYSTEM_FAULT", None, float(n), "DB_STORAGE_ERROR", "synthetic", body)


def snapshot(faults: FaultStore) -> dict:
    store = NoticeStore(DB)
    with store.transaction() as db:
        rows = db.execute("SELECT event_id, original FROM exception_notices ORDER BY event_id").fetchall()
    return {
        "unsafe": faults.unsafe,
        "journal": len(faults.events),
        "states": {k: v["opened_at"] for k, v in faults.snapshot().items()},
        "pause_history": faults.pause_history()[1],
        "manual_paused": ControlStore(DB).current()[0],
        "pending_files": sorted(p.name for p in JOURNAL.glob("*.pending")),
        "notices": {r["event_id"]: sha256(r["original"]).hexdigest() for r in rows},
        "original": sha256(notice(1).encode()).hexdigest(),
    }


def seed() -> dict:
    JOURNAL.mkdir(mode=0o700, parents=True)
    (JOURNAL / ".volume-id").write_text(VOLUME_ID, encoding="utf8")
    DB.parent.mkdir(mode=0o700)
    faults = FaultStore(DB, SOURCE, JOURNAL, VOLUME_ID)
    controller = FaultController(faults, Policy())
    controller.observe("DB", "DB_ERROR", 100.0)
    for i in range(5):
        controller.observe("GET", "5XX", 110.0 + i)
    ControlStore(DB).set_paused(True, "volume-ops")
    store = NoticeStore(DB)
    ingress = NoticeIngress(store, JOURNAL, VOLUME_ID)
    with patch.object(store, "insert", return_value=SaveReceipt.UNAVAILABLE):  # Database down.
        receipt = ingress.save(notice(1))
    return {"receipt": str(receipt), **snapshot(faults)}


def interrupt() -> None:
    faults = FaultStore(DB, SOURCE, JOURNAL, VOLUME_ID)
    store = NoticeStore(DB)
    ingress = NoticeIngress(store, JOURNAL, VOLUME_ID)

    def crash(name):
        print(json.dumps({"crashed_after_insert": True, **snapshot(faults)}), flush=True)
        os._exit(137)  # The row is committed, the spool file is not yet marked complete.

    with patch.object(ingress.files, "complete", side_effect=crash):
        ingress.reconcile(SOURCE)


def verify() -> dict:
    faults = FaultStore(DB, SOURCE, JOURNAL, VOLUME_ID)
    ingress = NoticeIngress(NoticeStore(DB), JOURNAL, VOLUME_ID)
    first = ingress.reconcile(SOURCE)
    second = ingress.reconcile(SOURCE)
    return {"reconciled": [first, second], **snapshot(faults)}


def probe() -> dict:
    faults = FaultStore(DB, SOURCE, JOURNAL, VOLUME_ID)
    DB.parent.mkdir(mode=0o700, exist_ok=True)
    store = NoticeStore(DB)
    with patch.object(store, "insert", return_value=SaveReceipt.UNAVAILABLE):  # Database down: spool only.
        receipt = NoticeIngress(store, JOURNAL, VOLUME_ID).save(notice(2))
    files = sorted(p.name for p in JOURNAL.iterdir()) if JOURNAL.exists() else None
    return {"unsafe": faults.unsafe, "receipt": str(receipt), "journal_files": files}


if __name__ == "__main__":
    phase = sys.argv[1]
    if phase == "interrupt":
        interrupt()
        print(json.dumps({"crashed_after_insert": False}))
    else:
        print(json.dumps({"seed": seed, "verify": verify, "probe": probe}[phase]()))
