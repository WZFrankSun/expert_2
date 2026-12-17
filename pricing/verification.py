"""Absolute verification schedule and cross-process exclusion for a single request."""
from concurrent.futures import Future
from contextlib import contextmanager
from hashlib import sha256
import os
from pathlib import Path
from threading import Thread
from time import monotonic
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .workflow import WorkflowPolicy


def verification_due(t0: float, attempts: int, paused: float, policy: "WorkflowPolicy") -> float | None:
    if attempts >= policy.verification_attempts:
        return None
    delays = policy.verification_delays
    count = attempts + 1
    elapsed = sum(delays[:count]) + max(0, count - len(delays)) * delays[-1]
    return t0 + paused + elapsed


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
def verification_guard(path: Path, request_id: str):
    directory = path.with_name(path.name + ".verify")
    directory.mkdir(mode=0o700, exist_ok=True)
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
