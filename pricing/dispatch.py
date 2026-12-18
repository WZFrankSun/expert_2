"""Bounded workflow pump. Only the pump reaps workers and updates fault state."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

import sqlite3

from integrations.sp_http import UpstreamError
from .fault_store import FaultStore
from .faults import FaultController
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
        self.read_probe = None
        store = FaultStore(workflow.service.store.path, policy.source_id or workflow.access.client_id,
                           policy.state_dir, policy.volume_id)
        workflow.store.faults = store
        workflow.store.policy = policy
        workflow.store.callback_enabled = workflow._result_client is not None
        self.faults = workflow.service.faults = FaultController(store, policy)

    def _reap(self):
        if self.read_probe and self.read_probe.done():
            probe, self.read_probe = self.read_probe, None
            probe.result()
        for future, lease in list(self.active.items()):
            if future.done():
                del self.active[future]
                error = future.exception()
                if isinstance(error, sqlite3.Error):
                    self.faults.observe("DB", "DB_ERROR", self.workflow._clock())
                self.workflow._completed(lease, error)

    def drain(self):
        if self.read_probe:
            wait([self.read_probe])
        if self.active:
            wait(self.active)
        self._reap()

    def close(self):
        self.pool.shutdown()
        self.delivery.shutdown()
        self._reap()

    def poll(self):
        started = self.tick(self.workflow._clock())
        futures = list(self.active)
        if self.read_probe:
            futures.append(self.read_probe)
        if futures:
            wait(futures, timeout=0.03, return_when=FIRST_COMPLETED)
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
        try:
            if not self.database_ready(now):
                return 0
            return self._tick(now)
        except sqlite3.Error:
            self.faults.observe("DB", "DB_ERROR", now)
            raise

    def database_ready(self, now):
        if self.faults.allow("DB", now):
            return True
        self.faults.store.mark_db_timeout(now, self.workflow._policy.fault_max_pause)
        if not self.faults.allow("DB", now, probe=True):
            return False
        try:
            ok = self.faults.store.probe_database(self.workflow.store.connect)
        except sqlite3.Error:
            ok = False
        self.faults.observe("DB", "SUCCESS" if ok else "DB_ERROR", self.workflow._clock())
        return self.faults.allow("DB", now)

    def _probe_get(self, target, permit):
        try:
            self.workflow.service._read(target, permit=permit)
        except UpstreamError:
            pass  # The shared read path recorded the actual transport outcome.
        finally:
            self.faults.release("GET")
            permit.release()

    def _start_read_probe(self, now):
        if self.read_probe or not self.faults.due("GET", now):
            return False
        target = self.workflow.store.probe_target(self.workflow.access)
        if target is None:
            return False
        permit = self.limits.reserve("GET")
        if not permit:
            return False
        if not self.faults.allow("GET", now, probe=True):
            permit.release()
            return False
        permit.probe = True
        self.read_probe = self.pool.submit(self._probe_get, target, permit)
        return True

    def _tick(self, now):
        flow = self.workflow
        self.faults.store.sync(flow.store.connect)
        if self.faults.store.unsafe:
            return 0
        flow._maintain(now)
        self._reap()
        if not self.faults.allow("DB", now):
            return 0
        flow.store.reconcile_pauses(flow.access.client_id, now)
        delivery_busy = any(item.kind == "DELIVERY" for item in self.active.values())
        free = self.capacity - len(self.active) + int(delivery_busy)
        get_ready = self.faults.allow("GET", now)
        started = int(free > 0 and not get_ready and self._start_read_probe(now))
        free -= int(self.read_probe is not None)
        # A separate delivery slot prevents a slow callback occupying a pricing slot.
        kinds = (["VERIFY", "POST", "NEW"] if get_ready else ["POST"]) if free else []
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
                if not self.faults.allow(channel, now):
                    if channel == "GET" or not self.faults.due(channel, now):
                        kinds.remove(kind)
                        continue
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
            if permit:
                now = self.workflow._clock()
                permit.probe = False
                if not self.faults.allow(permit.channel, now):
                    if permit.channel == "GET" or not self.faults.allow(permit.channel, now, probe=True):
                        self.workflow.store.save_claim(lease, lease.state)
                        return
                    permit.probe = True
            self.workflow._execute(lease, permit)
        finally:
            if permit is not None:
                if getattr(permit, "probe", False):
                    self.faults.release(permit.channel)
                permit.release()
