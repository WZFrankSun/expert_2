"""Append-only fault facts, independent of the business database."""
import json
import logging
from hashlib import sha256
from pathlib import Path
from threading import RLock
from uuid import uuid4

from .db.tx import tx
from .durable import DurableFiles


def initial():
    return dict(version=0, failures=0, outcome=None, first_failure=None, opened_at=None,
                next_probe=None, last_probe=None, successes=0)


LOCAL_VOLUME = "local"  # 本机试用目录的固定标识


def local_journal(local_dir: Path) -> Path:
    """未配置 WORKFLOW_STATE_DIR 时，本机试用的故障日志目录。"""
    return Path(local_dir).absolute() / "faults"


class FaultStore:
    def __init__(self, root: Path, source: str, volume_id: str | None = None):
        """volume_id 为空表示本机试用，目录可自动创建；正式目录必须给出卷标识，缺失即停止，绝不新建。"""
        self.lock = RLock()
        self.source = source
        self.prefix = "fault-" + sha256(source.encode()).hexdigest() + "-"
        self.states = {key: initial() for key in ("GET", "POST", "RESULT", "DB")}
        self.events = []
        self.synced = -1
        self.unsafe = False
        try:
            if volume_id is None:
                volume_id = LOCAL_VOLUME
                if not root.exists():
                    root.mkdir(mode=0o700, parents=True)
                    (root / ".volume-id").write_text(volume_id, encoding="utf8")
            self.files = DurableFiles(root, volume_id)
            self.files.check()
            for item in sorted(root.glob(self.prefix + "*.json")):
                raw = self.files.path(item.name).read_bytes()
                if item.name != self._key(raw):
                    raise ValueError("Invalid fault sequence or digest")
                event = json.loads(raw)
                if event["source"] != source or event["sequence"] != len(self.events) + 1:
                    raise ValueError("Invalid fault history")
                self.states[event["domain"]] = event["state"]
                self.events.append(event)
        except (OSError, ValueError, KeyError, TypeError):
            self.stop()

    def stop(self):
        self.unsafe = True
        logging.getLogger(__name__).critical("Fault journal unavailable; manual review required")

    def snapshot(self) -> dict:
        with self.lock:
            return {key: dict(state) for key, state in self.states.items()}

    def _key(self, raw):
        return f"{self.prefix}{len(self.events)+1:020d}-{sha256(raw).hexdigest()}.json"

    def append(self, domain, at, outcome, state):
        state["version"] += 1
        event = dict(source=self.source, sequence=len(self.events)+1, event_id=uuid4().hex,
                     domain=domain, at=at, outcome=outcome, state=state)
        raw = json.dumps(event, sort_keys=True, allow_nan=False).encode()
        try:
            self.files.publish(self._key(raw), raw)
        except (ValueError, OSError):
            self.stop()
            return
        self.events.append(event)
        self.states[domain] = state

    def pause_history(self):
        """Rebuild half-open intervals from immutable transitions, not process uptime."""
        with self.lock:
            opened = {}
            intervals = []
            for event in self.events:
                domain = event["domain"]
                start = event["state"]["opened_at"]
                if start is not None:
                    opened[domain] = start
                elif domain in opened:
                    intervals.append((opened.pop(domain), event["at"], domain))
            intervals.extend((start, None, domain) for domain, start in opened.items())
            return len(self.events), sorted(intervals, key=lambda span: span[0])

    def mark_db_timeout(self, now, limit):
        with self.lock:
            state = self.states["DB"]
            start = state["opened_at"]
            if (not self.unsafe and start is not None and now >= start + limit
                    and not state.get("reconcile_required")):
                self.append("DB", start + limit, "RECONCILE_REQUIRED", dict(state, reconcile_required=True))

    def verified(self):
        if self.unsafe:
            return False
        try:
            self.files.check()
        except (OSError, ValueError):
            self.stop()
            return False
        return True

    def sync(self, pool):
        with self.lock:
            if self.synced != len(self.events) and self.verified():
                if self.probe_database(pool):
                    self.synced = len(self.events)

    def probe_database(self, pool):
        """一次已提交的写入加回读，并补写所有缺失的故障事实。

        写入事务提交后，用另一个新事务回读 token：提交结果不确定（CommitUncertain）时不会当作成功，
        调用方按数据库故障处理；下一轮探测会重新补写并回读。
        """
        with self.lock:
            with tx(pool) as db:
                db.execute("SELECT 1 FROM pricing_tasks LIMIT 1")
                saved = db.execute("SELECT seq,body FROM fault_facts WHERE source=%s ORDER BY seq DESC LIMIT 1",
                                   (self.source,)).fetchone()
                count = saved[0] if saved else 0
                if count and (count > len(self.events) or json.loads(saved[1]) != self.events[count-1]):
                    self.stop()
                    return False
                if self.events[count:]:
                    db.executemany("INSERT INTO fault_facts (source, seq, body) VALUES (%s,%s,%s)",
                                   [(self.source, e["sequence"], json.dumps(e)) for e in self.events[count:]])
                token = uuid4().hex
                db.execute("INSERT INTO fault_probe (source, token) VALUES (%s,%s) AS new "
                           "ON DUPLICATE KEY UPDATE token=new.token", (self.source, token))
            with tx(pool) as db:
                row = db.execute("SELECT token FROM fault_probe WHERE source=%s", (self.source,)).fetchone()
            return row is not None and row[0] == token
