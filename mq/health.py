"""Event-loop owned Kafka observations. Only sanitized snapshots cross into storage."""
import asyncio
import json
import logging
import sqlite3
from contextlib import closing
from hashlib import sha256
from dataclasses import asdict, dataclass
from pathlib import Path
from time import time

_LOG = logging.getLogger(__name__)
_REASONS = {"BACKOFF", "MANUAL", "VALIDATING", "DRAINING", "LOST", "OffsetInvalid",
            "SourceOrPositionInvalid", "OffsetRegression", "TimeoutError", "OperationalError",
            "DatabaseUnavailable", "PermissionError", "NoticeConflict", "NoticeFailure",
            "NoticeUnknown", "ManualIntervention", "AUTH", "DATABASE", "OTHER"}
_EVENTS = ("ENQUEUED", "DUPLICATE", "FAILED", "DLQ_ACK", "DLQ_FAILED", "COMMIT_FAILED",
           "REBALANCE")


@dataclass(frozen=True)
class PartitionStatus:
    reason: str | None
    paused_since: float | None
    recovered_at: float | None
    lag: int | None
    sampled_at: float | None


@dataclass(frozen=True)
class HealthSnapshot:
    state: str
    observed_at: float | None
    expires_at: float | None
    stale: bool
    running: bool
    database_ok: bool
    authenticated: bool
    storage_ok: bool
    last_poll: float | None
    last_rebalance: float | None
    heartbeat_observable: bool
    partitions: dict[int, PartitionStatus]
    events: dict[str, int]
    unique_dlq: int | None
    pending: int
    failed: int
    oldest_seconds: float


class Health:
    """One instance per source. All timestamps are Unix seconds, never monotonic ticks."""

    def __init__(self, *, source_id='local', ttl=30, poll_timeout=300):
        if ttl <= 0 or poll_timeout <= 0:
            raise ValueError("Invalid freshness limits")
        self.source = sha256(source_id.encode()).hexdigest()[:12]
        self.ttl = ttl
        self.poll_timeout = poll_timeout
        self.observed_at = self.last_poll = self.last_rebalance = None
        self.running = False
        self.database_ok = self.authenticated = self.storage_ok = True
        self.partitions = {}
        self.events = dict.fromkeys(_EVENTS, 0)
        self.unique_dlq = self.oldest_at = None
        self.pending = self.failed = 0
        self._failures = {}

    def record(self, event, now):
        self.events[event] += 1
        if event == "REBALANCE":
            self.last_rebalance = now

    def backlog(self, *, pending, failed, oldest_at, unique_dlq):
        # Distinct count comes from the durable audit, never an unbounded set of IDs.
        self.pending, self.failed = pending, failed
        self.oldest_at, self.unique_dlq = oldest_at, unique_dlq

    def lag(self, partition, committed, end, now):
        part = self.partitions[partition]
        value = None
        if committed is not None and end is not None and 0 <= committed <= end:
            value = end - committed
        self.partitions[partition] = PartitionStatus(
            part.reason, part.paused_since, part.recovered_at, value, now)

    def observe(self, now, reasons, *, last_poll, running=True, database_ok=True, authenticated=True):
        """Pass all assigned partition numbers, with None for healthy or busy workers."""
        current = {}
        for number, reason in reasons.items():
            if type(number) is not int or number < 0:
                raise ValueError("Invalid partition")
            if reason is not None and reason not in _REASONS:
                reason = "OTHER"
            previous = self.partitions.get(number, PartitionStatus(None, None, None, None, None))
            recovered = previous.recovered_at
            if previous.reason and not reason:
                recovered = now
                self.recovered(number)
            since = previous.paused_since if previous.reason else now
            current[number] = PartitionStatus(reason, since if reason else None, recovered,
                                              previous.lag, previous.sampled_at)
        self.partitions = current
        self.observed_at, self.last_poll = now, last_poll
        self.running, self.database_ok, self.authenticated = running, database_ok, authenticated

    async def sample(self, consumer, *, running, database_ok, authenticated):
        """Background sampler. Discard offset responses from superseded assignments."""
        transport = consumer.transport
        assigned = dict(consumer.states)

        async def positions(tp):
            try:
                committed, start, end = await transport.positions(tp)
                if committed is not None and start <= committed <= end:
                    return committed, end
            except Exception:
                # A missing sample must not alter ownership or trigger seek/commit.
                pass
            return None, None

        samples = await asyncio.gather(*(positions(tp) for tp in assigned))
        now = time()
        reasons = {}
        for tp, state in consumer.states.items():
            healthy = state.phase in ("ASSIGNED", "PROCESSING", "COMMITTING")
            reasons[tp[1]] = None if healthy else (state.reason or state.phase)
        poll = now - max(0, transport.clock() - transport.last_poll)
        self.observe(now, reasons, last_poll=poll, running=running, database_ok=database_ok,
                     authenticated=authenticated)
        for tp, (committed, end) in zip(assigned, samples):
            if consumer.states.get(tp) is assigned[tp]:
                self.lag(tp[1], committed, end, now)
            elif tp in consumer.states:
                self.lag(tp[1], None, None, now)

    def failure(self, partition, reason):
        """Call per failed attempt, independently of snapshot frequency."""
        if type(partition) is not int or partition < 0:
            raise ValueError("Invalid partition")
        key = (partition, reason if reason in _REASONS else "OTHER")
        count = self._failures[key] = self._failures.get(key, 0) + 1
        if count == 3:
            _LOG.critical("kafka_failure source=%s partition=%d reason=%s", self.source, *key)

    def recovered(self, partition):
        for key in list(self._failures):
            if key[0] == partition:
                del self._failures[key]
                _LOG.info("kafka_recovered source=%s partition=%d reason=%s", self.source, *key)

    def snapshot(self, now: float) -> HealthSnapshot:
        expires = None
        if self.observed_at is not None and self.last_poll is not None:
            expires = min(self.observed_at + self.ttl, self.last_poll + self.poll_timeout)
        stale = expires is None or now >= expires
        paused = sum(p.reason is not None for p in self.partitions.values())
        if (stale or not self.running or not self.database_ok or not self.authenticated
                or paused == len(self.partitions)):
            state = "UNAVAILABLE"
        elif paused or self.pending or self.failed or not self.storage_ok:
            state = "DEGRADED"
        else:
            state = "HEALTHY"
        parts = {}
        for number, p in self.partitions.items():
            lag = p.lag if p.sampled_at is not None and now < p.sampled_at + self.ttl else None
            parts[number] = PartitionStatus(p.reason, p.paused_since, p.recovered_at, lag, p.sampled_at)
        age = max(0, now - self.oldest_at) if self.oldest_at is not None else 0
        return HealthSnapshot(state, self.observed_at, expires, stale, self.running, self.database_ok,
                              self.authenticated, self.storage_ok, self.last_poll, self.last_rebalance,
                              False, parts, self.events.copy(), self.unique_dlq, self.pending,
                              self.failed, age)

    async def persist(self, path, *, interval=5):
        if not 0 < interval < self.ttl:
            raise ValueError("Invalid snapshot interval")
        while True:
            try:
                await asyncio.to_thread(write_snapshot, path, self.snapshot(time()))
            except (OSError, sqlite3.Error):
                if self.storage_ok:
                    _LOG.error("kafka_snapshot_unavailable")
                self.storage_ok = False
            else:
                if not self.storage_ok:
                    _LOG.info("kafka_snapshot_recovered")
                self.storage_ok = True
            await asyncio.sleep(interval)


def write_snapshot(path, snapshot):
    with closing(sqlite3.connect(path, timeout=1)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS kafka_health (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
        db.execute("INSERT INTO kafka_health VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET body=excluded.body",
                   (json.dumps(asdict(snapshot), allow_nan=False),))


def read_snapshot(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        row = db.execute("SELECT body FROM kafka_health WHERE id=1").fetchone()
    if not row:
        raise RuntimeError("No health snapshot")
    data = json.loads(row[0])
    if data["expires_at"] is None or now >= data["expires_at"]:
        data.update(stale=True, state="UNAVAILABLE")
        for part in data["partitions"].values():
            part["lag"] = None
    return data
