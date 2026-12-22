"""MySQL adapter for immutable notifications and their separate delivery history."""
import logging
from dataclasses import dataclass
from threading import RLock
from uuid import uuid4
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from hashlib import sha256
from time import time

import pymysql

from .db.errors import CommitUncertain, DatabaseUnavailable, Kind, PoolClosed, PoolTimeout, classify
from .db.tx import Row, Tx, tx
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

    def __init__(self, pool, *, clock: Callable[[], float] = time):
        self.pool = pool
        self.clock = clock

    @contextmanager
    def transaction(self) -> Iterator[Tx]:
        with tx(self.pool) as db:
            yield db

    @staticmethod
    def _audit(db, event_id, now, action, actor=None, error=None):
        db.execute("""INSERT INTO exception_notice_events(event_id, at, action, actor, error)
                      VALUES (%s, %s, %s, %s, %s)""", (event_id, now, action, actor, error))

    @staticmethod
    def _event(row: Row) -> NoticeEvent:
        raw = row["original"]
        if sha256(raw).digest() != row["digest"]:
            raise ValueError("Damaged notification")
        event = NoticeEvent.decode(raw)
        if event.event_id != row["event_id"] or event.source_id != row["source_id"]:
            raise ValueError("Stored notification identity mismatch")
        return event

    def insert(self, event: NoticeEvent) -> SaveReceipt:
        raw = event.encode()
        try:
            for _ in range(2):
                try:
                    with self.transaction() as db:
                        row = db.execute("SELECT * FROM exception_notices WHERE event_id=%s FOR UPDATE",
                                         (event.event_id,)).fetchone()
                        if row is not None:
                            if self._event(row) != event or row["original"] != raw:
                                return SaveReceipt.CONFLICT
                            return SaveReceipt.DUPLICATE_DB
                        now = self.clock()
                        db.execute("""INSERT INTO exception_notices (event_id, source_id, original, digest, status, due)
                                      VALUES (%s, %s, %s, %s, 'PENDING', %s)""",
                                   (event.event_id, event.source_id, raw, sha256(raw).digest(), now))
                        self._audit(db, event.event_id, now, "STORED")
                    return SaveReceipt.STORED
                except pymysql.err.IntegrityError as exc:
                    if exc.args[0] != 1062:
                        raise
                    # 并发的同一事件已提交：回到循环开头，按已存在记录判定重复或冲突。
        except CommitUncertain:
            return SaveReceipt.UNKNOWN
        except (PoolTimeout, PoolClosed, DatabaseUnavailable, OSError):
            return SaveReceipt.UNAVAILABLE
        except pymysql.MySQLError as exc:
            # 事务内的失败尚未提交；连接/锁类故障可重试，其余数据错误无法确认状态。
            return SaveReceipt.UNAVAILABLE if classify(exc) is not Kind.OTHER else SaveReceipt.UNKNOWN
        except (ValueError, TypeError, KeyError, OverflowError):
            return SaveReceipt.UNKNOWN
        return SaveReceipt.UNKNOWN

    def backlog(self, source_id: str) -> dict[str, int]:
        with self.transaction() as db:
            return dict(db.execute("""SELECT status, COUNT(*) FROM exception_notices
                                      WHERE source_id=%s AND status <> 'SENT' GROUP BY status""", (source_id,)))

    def claim_due(self, source_id: str, now: float) -> NoticeLease | None:
        with self.lock, self.transaction() as db:
            rows = db.execute("""SELECT * FROM exception_notices WHERE source_id=%s AND
                ((status='PENDING' AND due<=%s) OR (status='SENDING' AND expires<=%s))
                ORDER BY COALESCE(due, expires), event_id LIMIT 50 FOR UPDATE SKIP LOCKED""",
                (source_id, now, now))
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
                db.execute("""UPDATE exception_notices SET status='SENDING', lease=%s, expires=%s, due=NULL,
                              attempts=attempts+%s, manual_attempts=manual_attempts+%s, last_attempt=%s,
                              version=version+1 WHERE event_id=%s""",
                           (token, now + 30, int(not manual), int(manual), now, event_id))
                self._audit(db, event_id, now, "SENDING", row["manual_actor"])
                return NoticeLease(event, token, row["version"] + 1, attempt, manual)
        return None

    def _fail(self, db, event_id, now, reason):
        db.execute("""UPDATE exception_notices SET status='FAILED', error=%s, lease=NULL,
                      expires=NULL, due=NULL, version=version+1 WHERE event_id=%s""", (reason, event_id))
        self._audit(db, event_id, now, "FAILED", error=reason)
        logging.getLogger(__name__).error("Notice isolated: %s", reason)

    def finish(self, lease: NoticeLease, now: float, error: str | None, due: float | None) -> bool:
        state = "PENDING" if due is not None else ("FAILED" if error else "SENT")
        with self.transaction() as db:
            row = db.execute("""SELECT manual_actor FROM exception_notices WHERE event_id=%s
                                AND status='SENDING' AND lease=%s AND version=%s FOR UPDATE""",
                             (lease.event.event_id, lease.token, lease.version)).fetchone()
            if row is None:
                return False
            db.execute("""UPDATE exception_notices SET status=%s, error=%s, due=%s, lease=NULL,
                          expires=NULL, version=version+1 WHERE event_id=%s""",
                       (state, error, due, lease.event.event_id))
            self._audit(db, lease.event.event_id, now, state, row["manual_actor"], error)
        return True

    def status(self, source_id: str, event_id: str) -> dict:
        with self.transaction() as db:
            row = db.execute("""SELECT event_id, status, attempts, manual_attempts, manual_actor,
                                due, last_attempt, error FROM exception_notices
                                WHERE source_id=%s AND event_id=%s""", (source_id, event_id)).fetchone()
            if row is None:
                raise ValueError("Notice not found")
            return dict(row)

    def failed(self, source_id: str) -> list[dict]:
        with self.transaction() as db:
            return [dict(row) for row in db.execute("""
                SELECT event_id, status, attempts, manual_attempts, manual_actor, last_attempt, error
                FROM exception_notices WHERE source_id=%s AND status='FAILED' ORDER BY last_attempt, event_id
            """, (source_id,))]

    def history(self, source_id: str, event_id: str) -> list[dict]:
        with self.transaction() as db:
            rows = db.execute("""SELECT h.event_id, h.at, h.action, h.actor, h.error
                                 FROM exception_notice_events h JOIN exception_notices n USING(event_id)
                                 WHERE n.source_id=%s AND n.event_id=%s ORDER BY h.id""", (source_id, event_id))
            result = [dict(row) for row in rows]
            if not result:
                raise ValueError("Notice not found")
            return result

    def request_resend(self, source_id: str, event_id: str, actor: str) -> None:
        with self.transaction() as db:
            row = db.execute("""SELECT * FROM exception_notices
                                WHERE source_id=%s AND event_id=%s AND status='FAILED' FOR UPDATE""",
                             (source_id, event_id)).fetchone()
            if row is None:
                raise ValueError("No matching failed notice")
            self._event(row)
            now = self.clock()
            db.execute("""UPDATE exception_notices SET status='PENDING', manual_actor=%s, due=%s,
                          version=version+1 WHERE event_id=%s""", (actor, now, event_id))
            self._audit(db, event_id, now, "RESEND_PENDING", actor)
