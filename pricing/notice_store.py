"""SQLite adapter for immutable notifications and their separate delivery history."""
import logging
import sqlite3
from dataclasses import dataclass
from threading import RLock
from uuid import uuid4
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path
from time import time

from .notices import NoticeEvent, SaveReceipt


@dataclass(frozen=True)
class NoticeLease:
    event: NoticeEvent
    token: str
    version: int
    attempt: int
    manual: bool


class NoticeStore:
    # Single serving process. Keep live requests pinned even after their crash lease expires.
    active: set[str] = set()
    lock = RLock()

    def __init__(self, path: Path, *, clock: Callable[[], float] = time):
        self.path = path
        self.clock = clock

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=FULL")
            with db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("""CREATE TABLE IF NOT EXISTS exception_notices (
                    event_id TEXT PRIMARY KEY NOT NULL, source_id TEXT NOT NULL,
                    original BLOB NOT NULL, digest BLOB NOT NULL, status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0, manual_attempts INTEGER NOT NULL DEFAULT 0,
                    manual_actor TEXT, due REAL, last_attempt REAL, error TEXT,
                    lease TEXT, expires REAL, version INTEGER NOT NULL DEFAULT 0)""")
                db.execute("""CREATE INDEX IF NOT EXISTS notice_due
                              ON exception_notices(source_id, status, due)""")
                db.execute("""CREATE TABLE IF NOT EXISTS exception_notice_events (
                    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL, at REAL NOT NULL,
                    action TEXT NOT NULL, actor TEXT, error TEXT)""")
                db.execute("""CREATE INDEX IF NOT EXISTS notice_history
                              ON exception_notice_events(event_id, id)""")
                yield db

    @staticmethod
    def _audit(db, event_id, now, action, actor=None, error=None):
        db.execute("""INSERT INTO exception_notice_events(event_id, at, action, actor, error)
                      VALUES (?, ?, ?, ?, ?)""", (event_id, now, action, actor, error))

    @staticmethod
    def _event(row: sqlite3.Row) -> NoticeEvent:
        raw = row["original"]
        if sha256(raw).digest() != row["digest"]:
            raise ValueError("Damaged notification")
        event = NoticeEvent.decode(raw)
        if event.event_id != row["event_id"] or event.source_id != row["source_id"]:
            raise ValueError("Stored notification identity mismatch")
        return event

    def insert(self, event: NoticeEvent) -> SaveReceipt:
        raw = event.encode()
        committing = False
        try:
            with self.transaction() as db:
                row = db.execute("SELECT * FROM exception_notices WHERE event_id=?", (event.event_id,)).fetchone()
                if row is not None:
                    if self._event(row) != event or row["original"] != raw:
                        return SaveReceipt.CONFLICT
                    return SaveReceipt.DUPLICATE_DB
                now = self.clock()
                db.execute("""INSERT INTO exception_notices(event_id, source_id, original, digest, status, due)
                              VALUES (?, ?, ?, ?, 'PENDING', ?)""",
                           (event.event_id, event.source_id, raw, sha256(raw).digest(), now))
                self._audit(db, event.event_id, now, "STORED")
                committing = True
        except sqlite3.OperationalError as exc:
            code = getattr(exc, "sqlite_errorcode", 0) & 255
            if not committing and code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_FULL,
                                            sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_READONLY, sqlite3.SQLITE_IOERR):
                return SaveReceipt.UNAVAILABLE
            return SaveReceipt.UNKNOWN
        except (sqlite3.DatabaseError, ValueError, TypeError, KeyError, OverflowError):
            return SaveReceipt.UNKNOWN
        return SaveReceipt.STORED

    def backlog(self, source_id: str) -> dict[str, int]:
        with self.transaction() as db:
            return dict(db.execute("""SELECT status, COUNT(*) FROM exception_notices
                                      WHERE source_id=? AND status <> 'SENT' GROUP BY status""", (source_id,)))

    def claim_due(self, source_id: str, now: float) -> NoticeLease | None:
        with self.lock, self.transaction() as db:
            rows = db.execute("""SELECT * FROM exception_notices WHERE source_id=? AND
                ((status='PENDING' AND due<=?) OR (status='SENDING' AND expires<=?))
                ORDER BY COALESCE(due, expires), event_id""", (source_id, now, now))
            for row in rows:
                if row["lease"] in self.active:
                    continue
                manual = row["manual_actor"] is not None
                event_id = row["event_id"]
                try:
                    event = self._event(row)
                except (ValueError, KeyError, TypeError, OverflowError):
                    self._fail(db, event_id, now, "INVALID_RECORD")
                    continue
                if row["status"] == "SENDING":
                    self._audit(db, event_id, now, "EXPIRED", row["manual_actor"])
                    if manual or row["attempts"] >= 4:
                        self._fail(db, event_id, now, "LEASE_EXPIRED")
                        continue
                attempt = row["manual_attempts" if manual else "attempts"] + 1
                token = uuid4().hex
                db.execute("""UPDATE exception_notices SET status='SENDING', lease=?, expires=?, due=NULL,
                              attempts=attempts+?, manual_attempts=manual_attempts+?, last_attempt=?,
                              version=version+1 WHERE event_id=?""",
                           (token, now + 30, int(not manual), int(manual), now, event_id))
                self._audit(db, event_id, now, "SENDING", row["manual_actor"])
                return NoticeLease(event, token, row["version"] + 1, attempt, manual)
        return None

    def _fail(self, db, event_id, now, reason):
        db.execute("""UPDATE exception_notices SET status='FAILED', error=?, lease=NULL,
                      expires=NULL, due=NULL, version=version+1 WHERE event_id=?""", (reason, event_id))
        self._audit(db, event_id, now, "FAILED", error=reason)
        logging.getLogger(__name__).error("Notice isolated: %s", reason)

    def finish(self, lease: NoticeLease, now: float, error: str | None, due: float | None) -> bool:
        state = "PENDING" if due is not None else ("FAILED" if error else "SENT")
        with self.transaction() as db:
            row = db.execute("""SELECT manual_actor FROM exception_notices WHERE event_id=?
                                AND status='SENDING' AND lease=? AND version=?""",
                             (lease.event.event_id, lease.token, lease.version)).fetchone()
            if row is None:
                return False
            db.execute("""UPDATE exception_notices SET status=?, error=?, due=?, lease=NULL,
                          expires=NULL, version=version+1 WHERE event_id=?""",
                       (state, error, due, lease.event.event_id))
            self._audit(db, lease.event.event_id, now, state, row["manual_actor"], error)
        return True

    def status(self, source_id: str, event_id: str) -> dict:
        with self.transaction() as db:
            row = db.execute("""SELECT event_id, status, attempts, manual_attempts, manual_actor,
                                due, last_attempt, error FROM exception_notices
                                WHERE source_id=? AND event_id=?""", (source_id, event_id)).fetchone()
            if row is None:
                raise ValueError("Notice not found")
            return dict(row)

    def failed(self, source_id: str) -> list[dict]:
        with self.transaction() as db:
            return [dict(row) for row in db.execute("""
                SELECT event_id, status, attempts, manual_attempts, manual_actor, last_attempt, error
                FROM exception_notices WHERE source_id=? AND status='FAILED' ORDER BY last_attempt, event_id
            """, (source_id,))]

    def history(self, source_id: str, event_id: str) -> list[dict]:
        with self.transaction() as db:
            rows = db.execute("""SELECT h.event_id, h.at, h.action, h.actor, h.error
                                 FROM exception_notice_events h JOIN exception_notices n USING(event_id)
                                 WHERE n.source_id=? AND n.event_id=? ORDER BY h.id""", (source_id, event_id))
            result = [dict(row) for row in rows]
            if not result:
                raise ValueError("Notice not found")
            return result

    def request_resend(self, source_id: str, event_id: str, actor: str) -> None:
        with self.transaction() as db:
            row = db.execute("""SELECT * FROM exception_notices
                                WHERE source_id=? AND event_id=? AND status='FAILED'""",
                             (source_id, event_id)).fetchone()
            if row is None:
                raise ValueError("No matching failed notice")
            self._event(row)
            now = self.clock()
            db.execute("""UPDATE exception_notices SET status='PENDING', manual_actor=?, due=?,
                          version=version+1 WHERE event_id=?""", (actor, now, event_id))
            self._audit(db, event_id, now, "RESEND_PENDING", actor)
