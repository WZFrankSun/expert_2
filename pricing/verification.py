"""Absolute verification schedule and cross-process exclusion for a single request."""
from concurrent.futures import Future
from contextlib import contextmanager
from hashlib import sha256
from math import ceil
import os
from pathlib import Path
from threading import Thread
from time import monotonic
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .workflow import WorkflowPolicy


# 到期前最后一次回查的提前量（秒），须大于一次读价的超时时间。
FINAL_CHECK_LEAD = 10.0


def final_check_lead(timeout: float) -> float:
    return min(FINAL_CHECK_LEAD, timeout / 2)


def catch_up_step(get_rps: int) -> float:
    """大量任务同时到期时，相邻两条截止时间错开的秒数：按读价限速的一半排队，保证每条都能先读到一次价。"""
    return 2 / get_rps


def effective_deadline(t0: float, paused: float, timeout: float) -> float:
    return t0 + timeout + paused


def pause_delta(intervals, since, now, ready, t0, finished, deadline):
    """Intersect each outage with its affected phase, then merge overlapping windows."""
    spans = []
    active = None
    for start, end, domain in intervals:
        left, right = since, now
        if domain == "RESULT":
            if finished is None:
                continue
            left = max(left, finished)
        elif domain == "POST":
            if ready is None:
                continue
            left = max(left, ready)
            right = min(x for x in (t0, finished, now) if x is not None)
        elif domain == "GET":
            if finished is not None:
                right = min(right, finished)
            if ready is not None and start < ready:
                spans.append((max(left, start), min(right, ready, end if end is not None else now)))
            if ready is not None:
                if t0 is None:
                    continue
                left = max(left, t0)
        current = (domain == "DB" or (domain == "RESULT" and finished is not None)
                   or (domain == "POST" and t0 is None and finished is None)
                   or (domain == "GET" and finished is None and (ready is None or t0 is not None)))
        if current and end is None and start <= now and left <= now:
            active = start if active is None else min(active, start)
        spans.append((max(start, left), min(end, right) if end is not None else right))

    total = verification = 0.0
    cursor = since
    for start, end in sorted(spans):
        start = max(start, cursor)
        if end <= start:
            continue
        if deadline is not None and start >= deadline + verification:
            continue  # No revival of a window which already expired before this fault.
        total += end - start
        if t0 is not None and deadline is not None:
            verification += max(0, end - max(start, t0))
        cursor = end
    return total, verification, active


def verification_due(t0: float, attempts: int, paused: float, policy: "WorkflowPolicy") -> float:
    delays = policy.verification_delays
    count = attempts + 1
    elapsed = sum(delays[:count]) + max(0, count - len(delays)) * delays[-1]
    return t0 + paused + elapsed


def next_check(t0: float, attempts: int, paused: float, policy: "WorkflowPolicy", now: float, deadline: float) -> float:
    """读价后仍无结论时的下一次执行时间；到期前固定留一次回查，之后只等截止。"""
    last = deadline - final_check_lead(policy.verification_timeout)
    if now >= last:
        return deadline
    due = verification_due(t0, attempts, paused, policy)
    step = policy.verification_delays[-1]
    if due < now and attempts + 1 >= len(policy.verification_delays):
        due += ceil((now - due) / step) * step  # 跳过错过的节点，不连续补查
    return min(max(due, now), last)


class ReadGuard:
    """Hold the OS lock until the actual read exits, even after the caller times out."""

    def __init__(self, handle):
        self.handle = handle
        self.pending = None

    def read(self, operation, seconds):
        future = self.pending = Future()
        end = monotonic() + seconds

        def run():
            try:
                remaining = end - monotonic()
                if remaining <= 0:
                    raise TimeoutError
                future.set_result(operation(remaining))
            except BaseException as exc:
                future.set_exception(exc)

        try:
            Thread(target=run, daemon=True, name="pricing-read").start()
        except BaseException:
            self.pending = None
            raise
        return future.result(timeout=max(0, end - monotonic()))

    def release(self):
        if self.pending is None:
            self.handle.close()
        else:
            self.pending.add_done_callback(lambda _: self.handle.close())


@contextmanager
def verification_guard(local_dir: Path, request_id: str):
    directory = local_dir / "verify"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    file = (directory / sha256(request_id.encode()).hexdigest()).open("a+b")
    try:
        if os.name == "nt":
            import msvcrt
            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        file.close()
        yield None
        return
    guard = ReadGuard(file)
    try:
        yield guard
    finally:
        guard.release()
