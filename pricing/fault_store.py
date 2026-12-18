"""Append-only fault facts, independent of the business SQLite connection."""
import json
import logging
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from threading import RLock
from uuid import uuid4

from .durable import DurableFiles


def initial():
    return dict(version=0, failures=0, outcome=None, first_failure=None, opened_at=None,
                next_probe=None, last_probe=None, successes=0)


class FaultStore:
    def __init__(self, path: Path, source: str, root=None, volume_id=None):
        self.lock = RLock()
        self.source = source
        self.prefix = "fault-" + sha256(source.encode()).hexdigest() + "-"
        self.states = {key: initial() for key in ("GET", "POST", "RESULT", "DB")}
        self.events = []
        self.synced = -1
        self.unsafe = False
        try:
            if root is None:
                # Local mode follows the existing database, never the system temp directory.
                root = path.absolute().with_name(path.name + ".faults")
                volume_id = "local-" + path.name
                if not root.exists():
                    root.mkdir(mode=0o700)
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

    def sync(self, connect):
        with self.lock:
            if self.synced != len(self.events) and self.verified():
                if self.probe_database(connect):
                    self.synced = len(self.events)

    def probe_database(self, connect):
        """A committed write plus readback, including replay of every missing fact."""
        with self.lock, closing(connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("SELECT 1 FROM pricing_tasks LIMIT 1")
            db.execute("""CREATE TABLE IF NOT EXISTS fault_facts (
                source TEXT, seq INTEGER, body TEXT, PRIMARY KEY(source, seq))""")
            saved = db.execute("SELECT seq,body FROM fault_facts WHERE source=? ORDER BY seq DESC LIMIT 1",
                               (self.source,)).fetchone()
            count = saved[0] if saved else 0
            if count and (count > len(self.events) or json.loads(saved[1]) != self.events[count-1]):
                self.stop()
                return False
            db.executemany("INSERT INTO fault_facts VALUES (?,?,?)",
                           [(self.source, e["sequence"], json.dumps(e)) for e in self.events[count:]])
            db.execute("CREATE TABLE IF NOT EXISTS fault_probe (source TEXT PRIMARY KEY, token TEXT)")
            token = uuid4().hex
            db.execute("INSERT OR REPLACE INTO fault_probe VALUES (?,?)", (self.source, token))
            return db.execute("SELECT token FROM fault_probe WHERE source=?", (self.source,)).fetchone()[0] == token
