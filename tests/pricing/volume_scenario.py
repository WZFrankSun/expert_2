"""Runs inside a disposable container. Prints one JSON line. Synthetic data only.

Phases: seed (database unreachable, normal stop), interrupt (abnormal exit during spool transfer),
verify (fresh container, same volume), probe (database unreachable, any volume: is it safe to use),
startup (the same directory check the service runs before it starts).
The first and last two run without a network, so the database outage is real, not patched.
"""

import json
import os
import sys
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from pricing.control_store import ControlStore
from pricing.db.pool import ConnectParams, make_pool
from pricing.db.tx import tx
from pricing.durable import DurableFiles, StateDirError
from pricing.fault_store import FaultStore
from pricing.faults import FaultController
from pricing.notice_spool import damaged
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeEvent, NoticeIngress

JOURNAL = Path("/state/journal")
VOLUME_ID = os.environ["P1_VOLUME_ID"]
SOURCE = "volume-test"
# The MySQL container's network namespace is shared, so the server is on the loopback address.
POOL = make_pool(ConnectParams("127.0.0.1", 3306, os.environ.get("P1_MYSQL_USER", ""),
                               os.environ.get("P1_MYSQL_PASSWORD", ""), os.environ.get("P1_MYSQL_DATABASE", "")), 2)


class Policy:
    fault_5xx_threshold = fault_timeout_threshold = 5
    fault_probe_interval, fault_recovery_successes, fault_max_pause = 30.0, 2, 1800.0


def notice(n: int) -> NoticeEvent:
    event_id = f"v1:{SOURCE}:p1:DB:OPENED:{n}.0"
    body = json.dumps({"event_id": event_id, "request_id": None, "error_code": "DB_STORAGE_ERROR"}).encode()
    return NoticeEvent(event_id, "P1", SOURCE, "SYSTEM_FAULT", None, float(n), "DB_STORAGE_ERROR", "synthetic", body)


def volume_state(faults: FaultStore) -> dict:
    """What the volume alone holds; readable while the database is down."""
    return {
        "unsafe": faults.unsafe,
        "journal": len(faults.events),
        "states": {k: v["opened_at"] for k, v in faults.snapshot().items()},
        "pause_history": faults.pause_history()[1],
        "pending_files": sorted(p.name for p in JOURNAL.glob("*.pending")),
        "original": sha256(notice(1).encode()).hexdigest(),
    }


def snapshot(faults: FaultStore) -> dict:
    with tx(POOL) as db:
        rows = db.execute("SELECT event_id, original FROM exception_notices ORDER BY event_id").fetchall()
    return {**volume_state(faults), "manual_paused": ControlStore(POOL).current()[0],
            "notices": {r["event_id"]: sha256(r["original"]).hexdigest() for r in rows}}


def seed() -> dict:
    JOURNAL.mkdir(mode=0o700, parents=True)
    (JOURNAL / ".volume-id").write_text(VOLUME_ID, encoding="utf8")
    faults = FaultStore(JOURNAL, SOURCE, VOLUME_ID)
    controller = FaultController(faults, Policy())
    controller.observe("DB", "DB_ERROR", 100.0)
    for i in range(5):
        controller.observe("GET", "5XX", 110.0 + i)
    receipt = NoticeIngress(NoticeStore(POOL), JOURNAL, VOLUME_ID).save(notice(1))
    return {"receipt": str(receipt), **volume_state(faults)}


def interrupt() -> None:
    faults = FaultStore(JOURNAL, SOURCE, VOLUME_ID)
    ingress = NoticeIngress(NoticeStore(POOL), JOURNAL, VOLUME_ID)

    def crash(name):
        print(json.dumps({"crashed_after_insert": True, **snapshot(faults)}), flush=True)
        os._exit(137)  # The row is committed, the spool file is not yet marked complete.

    with patch.object(ingress.files, "complete", side_effect=crash):
        ingress.reconcile(SOURCE)


def verify() -> dict:
    faults = FaultStore(JOURNAL, SOURCE, VOLUME_ID)
    ingress = NoticeIngress(NoticeStore(POOL), JOURNAL, VOLUME_ID)
    first = ingress.reconcile(SOURCE)
    second = ingress.reconcile(SOURCE)
    return {"reconciled": [first, second], **snapshot(faults)}


def probe() -> dict:
    faults = FaultStore(JOURNAL, SOURCE, VOLUME_ID)
    receipt = NoticeIngress(NoticeStore(POOL), JOURNAL, VOLUME_ID).save(notice(2))
    files = sorted(p.name for p in JOURNAL.iterdir()) if JOURNAL.exists() else None
    return {"unsafe": faults.unsafe, "receipt": str(receipt), "journal_files": files}


def startup() -> dict:
    files = DurableFiles(JOURNAL, VOLUME_ID)
    try:
        files.ready("WORKFLOW_STATE_DIR")
    except StateDirError as exc:
        return {"refused": str(exc)}
    return {"refused": None, "damaged": damaged(files), "leftover": [p.name for p in JOURNAL.glob("startup-*")]}


if __name__ == "__main__":
    phase = sys.argv[1]
    if phase == "interrupt":
        interrupt()
        print(json.dumps({"crashed_after_insert": False}))
    else:
        print(json.dumps({"seed": seed, "verify": verify, "probe": probe, "startup": startup}[phase]()))
