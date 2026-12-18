"""Bounded workflow pump. Only the pump reaps workers and updates fault state."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from .rate_limit import RateLimits
from .workflow_store import InvalidTask


class Dispatcher:
    def __init__(self, workflow):
        self.workflow = workflow
        policy = workflow._policy
        self.capacity = policy.concurrency
        self.pool = ThreadPoolExecutor(self.capacity, thread_name_prefix="pricing")
        self.delivery = ThreadPoolExecutor(1, thread_name_prefix="result")
        self.active = {}
        self.limits = RateLimits(policy.get_rps, policy.post_rps, policy.result_rps)
        workflow.service.limits = self.limits
        workflow.service.backoff = next(iter(policy.submission_retry_delays), 2)
        self.waiting = {}

    def _reap(self):
        for future, lease in list(self.active.items()):
            if future.done():
                del self.active[future]
                self.workflow._completed(lease, future.exception())

    def drain(self):
        if self.active:
            wait(self.active)
        self._reap()

    def close(self):
        self.pool.shutdown()
        self.delivery.shutdown()
        self._reap()

    def poll(self):
        started = self.tick(self.workflow._clock())
        if self.active:
            wait(self.active, timeout=0.03, return_when=FIRST_COMPLETED)
            return True
        return bool(started)

    def _order(self, heads, now):
        for kind in heads:
            self.waiting.setdefault(kind, now)

        def priority(kind):
            due, deadline = heads[kind]
            if kind == "VERIFY" and deadline <= now + 1:
                return -1, deadline
            # Rotate aged queues so a continuous backlog of verifies cannot starve prechecks.
            since = self.waiting[kind]
            if now - since >= 1:
                return 0, since
            return (1 if kind == "VERIFY" else 2), due
        return sorted(heads, key=priority)

    def tick(self, now: float) -> int:
        flow = self.workflow
        flow._maintain(now)
        self._reap()
        delivery_busy = any(item.kind == "DELIVERY" for item in self.active.values())
        free = self.capacity - len(self.active) + int(delivery_busy)
        started = 0
        # A separate delivery slot prevents a slow callback occupying a pricing slot.
        kinds = ["VERIFY", "POST", "NEW"] if free else []
        if flow._result_client is not None and not delivery_busy:
            kinds.append("DELIVERY")
        while kinds:
            heads = flow.store.due_heads(flow.access.client_id, now, kinds)
            for kind in kinds:
                if kind not in heads:
                    self.waiting.pop(kind, None)
            if not heads:
                break
            for kind in self._order(heads, now):
                expired = kind == "VERIFY" and heads[kind][1] <= now
                channel = {"POST": "POST", "DELIVERY": "RESULT"}.get(kind, "GET")
                permit = None if expired else self.limits.reserve(channel)
                if not expired and permit is None:
                    kinds.remove(kind)
                    continue
                try:
                    lease = flow.store.claim_due(flow.access.client_id, now, "EXPIRED" if expired else kind)
                    if lease is None:
                        kinds.remove(kind)
                        continue
                    pool = self.delivery if kind == "DELIVERY" else self.pool
                    future = pool.submit(self._execute, lease, permit)
                    self.active[future] = lease
                    permit = None  # Ownership passed to the worker.
                    self.waiting.pop(kind, None)
                    started += 1
                    if kind == "DELIVERY":
                        kinds.remove(kind)
                    else:
                        free -= 1
                        if not free:
                            kinds = [k for k in kinds if k == "DELIVERY"]
                except InvalidTask as exc:
                    flow._record_fault(exc.request_id, exc.__cause__ or exc, exc.version, None)
                    kinds.remove(kind)
                finally:
                    if permit is not None:
                        permit.release()
                break
        return started

    def _execute(self, lease, permit):
        try:
            self.workflow._execute(lease, permit)
        finally:
            if permit is not None:
                permit.release()
