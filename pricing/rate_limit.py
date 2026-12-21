"""Monotonic sliding windows. A reservation is charged only at request start."""
from collections import deque
from threading import Condition
from time import monotonic


class Permit:
    def __init__(self, limits, channel):
        self.limits = limits
        self.channel = channel
        self.pending = True

    def bind(self, client):
        # Concrete transports charge after TLS/session setup. Simple adapters start here.
        if hasattr(type(client), "with_start"):
            return client.with_start(self.start)
        self.start()
        return client

    def start(self):
        self._finish(True)

    def release(self):
        self._finish(False)

    def _finish(self, started):
        limits = self.limits
        with limits.changed:
            if not self.pending:
                return
            self.pending = False
            limits.reserved[self.channel] -= 1
            if started:
                limits.starts[self.channel].append(limits.clock())
            limits.changed.notify_all()


class RateLimits:
    def __init__(self, get_rps=5, post_rps=2, result_rps=5, *, clock=monotonic):
        self.clock = clock
        self.caps = {"GET": get_rps, "POST": post_rps, "RESULT": result_rps}
        if any(type(n) is not int or n < 1 for n in self.caps.values()):
            raise ValueError("Request rates must be positive integers")
        self.starts = {key: deque() for key in self.caps}
        self.reserved = dict.fromkeys(self.caps, 0)
        self.blocked = dict.fromkeys(self.caps, 0.0)
        self.manual = {key: deque() for key in self.caps}
        self.waiting = {}
        self.changed = Condition()

    def _available(self, channel, now):
        starts = self.starts[channel]
        while starts and starts[0] + 1 <= now:
            starts.popleft()
        return now >= self.blocked[channel] and len(starts) + self.reserved[channel] < self.caps[channel]

    def try_acquire(self, channel: str, now: float) -> bool:
        with self.changed:
            if not self._available(channel, now):
                return False
            self.starts[channel].append(now)
            return True

    def defer(self, channel, seconds):
        with self.changed:
            self.blocked[channel] = max(self.blocked[channel], self.clock() + seconds)
            self.changed.notify_all()

    def reserve(self, channel):
        """Background work never sleeps in the pool. Age past a busy manual queue."""
        with self.changed:
            now = self.clock()
            since, _ = self.waiting.get(channel, (now, now))
            if not self._available(channel, now) or (self.manual[channel] and now - since < 1):
                self.waiting[channel] = since, now
                return None
            self.waiting.pop(channel, None)
            self.reserved[channel] += 1
            return Permit(self, channel)

    def manual_permit(self, channel, timeout=None):
        """Wait in FIFO order for a manual permit. Return None once `timeout` seconds pass."""
        ticket = object()
        with self.changed:
            queue = self.manual[channel]
            queue.append(ticket)
            give_up = None if timeout is None else self.clock() + timeout
            try:
                while True:
                    now = self.clock()
                    since, last = self.waiting.get(channel, (now, now))
                    aged = now - since >= 1 and now - last < 0.3
                    if queue[0] is ticket and not aged and self._available(channel, now):
                        self.reserved[channel] += 1
                        return Permit(self, channel)
                    if give_up is not None and now >= give_up:
                        return None
                    self.changed.wait(0.03)
            finally:
                queue.remove(ticket)
                self.changed.notify_all()
