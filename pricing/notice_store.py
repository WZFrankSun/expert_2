"""SQLite adapter for immutable notifications and their separate delivery history."""
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path
from time import time

from .notices import NoticeEvent, SaveReceipt


class NoticeStore:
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
