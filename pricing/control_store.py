"""Service-wide manual control. The last audit entry is the current state."""

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from time import time


class ControlStore:
    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            self.initialize(db)

    @staticmethod
    def initialize(db: sqlite3.Connection) -> None:
        db.execute("""CREATE TABLE IF NOT EXISTS workflow_controls (
            id INTEGER PRIMARY KEY, paused INTEGER NOT NULL, epoch INTEGER NOT NULL,
            actor TEXT NOT NULL, event_at REAL NOT NULL
        )""")

    @staticmethod
    def read(db: sqlite3.Connection) -> tuple[bool, int]:
        row = db.execute("SELECT paused, epoch FROM workflow_controls ORDER BY id DESC LIMIT 1").fetchone()
        return (bool(row[0]), row[1]) if row else (False, 0)

    def current(self) -> tuple[bool, int]:
        with closing(sqlite3.connect(self.path)) as db:
            return self.read(db)

    def set_paused(self, paused: bool, actor: str) -> int:
        if type(paused) is not bool or not actor.strip() or len(actor) > 128 or not actor.isprintable():
            raise ValueError("A boolean pause state and printable operator are required")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            previous, epoch = self.read(db)
            epoch += int(previous != paused)
            db.execute("INSERT INTO workflow_controls(paused, epoch, actor, event_at) VALUES (?, ?, ?, ?)",
                       (paused, epoch, actor.strip(), time()))
            return epoch


@dataclass(frozen=True)
class SubmissionGuard:
    epoch: int
    version: int
    token: str

    def allows(self, db: sqlite3.Connection, client_id: str, request_id: str) -> bool:
        if ControlStore.read(db) != (False, self.epoch):
            return False
        return db.execute("""
            SELECT 1 FROM pricing_tasks WHERE client_id=? AND request_id=? AND stage='PRECHECK'
                AND version=? AND claim_token=? AND paused_at IS NULL AND outcome='null'
        """, (client_id, request_id, self.version, self.token)).fetchone() is not None
