"""Bounded workflow pump. Only the pump reaps workers and updates fault state."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

import logging

from integrations.sp_http import UpstreamError
from .db.errors import DB_ERRORS, is_outage
from .fault_store import FaultStore, local_journal
from .notice_store import NoticeStore
from .notices import NoticeIngress, SystemEvents, SystemNoticePublisher
from .faults import FaultController
from .rate_limit import RateLimits
from .result_delivery import ResultDispatcher, run_leased
from .verification import FINAL_CHECK_LEAD
from .workflow_store import InvalidTask


class Dispatcher:
    def __init__(self, workflow):
        self.workflow = workflow
        policy = workflow._policy
        self.capacity = policy.concurrency
        self.pool = ThreadPoolExecutor(self.capacity, thread_name_prefix="pricing")
        self.active = {}
        self.limits = RateLimits(policy.get_rps, policy.post_rps, policy.result_rps)
        workflow.service.limits = self.limits
        workflow.service.backoff = next(iter(policy.submission_retry_delays), 2)
        self.waiting = {}
        self.read_probe = None
        store = FaultStore(policy.state_dir or local_journal(workflow.service.store.local_dir),
                           policy.source_id or workflow.access.client_id,
                           policy.volume_id if policy.state_dir else None)
        workflow.store.faults = store
        workflow.store.policy = policy
        workflow.store.callback_enabled = workflow._result_client is not None
        self.faults = workflow.service.faults = FaultController(store, policy)
        # Results use their own bounded pool and RESULT quota, never a pricing slot.
        self.results = ResultDispatcher(workflow, self.limits, self.faults)
        # System notices share the fault journal's verified volume and the P1/P3 notice ingress.
        self.notices = None
        files = getattr(store, "files", None)
        if files is not None and not store.unsafe:
            ingress = NoticeIngress(NoticeStore(workflow.service.store.pool), files.root, files.volume_id)
            self.notices = SystemNoticePublisher(store, ingress, SystemEvents(store.source))

    def _reap(self):
        if self.read_probe and self.read_probe.done():
            probe, self.read_probe = self.read_probe, None
            probe.result()
        self.results.reap()
        for future, lease in list(self.active.items()):
            if future.done():
                del self.active[future]
                error = future.exception()
                if is_outage(error):
                    self.faults.observe("DB", "DB_ERROR", self.workflow._clock())
                self.workflow._completed(lease, error)

    def drain(self):
        if self.read_probe:
            wait([self.read_probe])
        if self.active:
            wait(self.active)
        self.results.drain()
        self._reap()

    def close(self):
        self.pool.shutdown()
        self.results.close()
        self._reap()

    def poll(self):
        started = self.tick(self.workflow._clock())
        futures = list(self.active) + list(self.results.active)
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
            if kind == "VERIFY" and deadline <= now + FINAL_CHECK_LEAD:
                return -1, deadline
            # Rotate aged queues so a continuous backlog of verifies cannot starve prechecks.
            since = self.waiting[kind]
            if now - since >= 1:
                return 0, since
            return (1 if kind == "VERIFY" else 2), due
        return sorted(heads, key=priority)

    def publish_notices(self) -> int:
        """Never let notice persistence block or fail pricing work."""
        if self.notices is None:
            return 0
        try:
            return self.notices.flush()
        except Exception as exc:
            logging.getLogger(__name__).error("System notice publish failed error=%s", type(exc).__name__)
            return 0

    def tick(self, now: float) -> int:
        self.publish_notices()
        try:
            if not self.database_ready(now):
                return 0
            return self._tick(now)
        except DB_ERRORS as error:
            if is_outage(error):
                self.faults.observe("DB", "DB_ERROR", now)
            raise

    def database_ready(self, now):
        if self.faults.allow("DB", now):
            return True
        self.faults.store.mark_db_timeout(now, self.workflow._policy.fault_max_pause)
        if not self.faults.allow("DB", now, probe=True):
            return False
        try:
            ok = self.faults.store.probe_database(self.workflow.store.pool)
        except DB_ERRORS:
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
        self.faults.store.sync(flow.store.pool)
        if self.faults.store.unsafe:
            return 0
        flow._maintain(now)
        self._reap()
        if not self.faults.allow("DB", now):
            return 0
        flow.store.reconcile_pauses(flow.access.client_id, now)
        free = self.capacity - len(self.active)
        get_ready = self.faults.allow("GET", now)
        started = int(free > 0 and not get_ready and self._start_read_probe(now))
        free -= int(self.read_probe is not None)
        kinds = (["VERIFY", "POST", "NEW"] if get_ready else ["POST"]) if free else []
        while kinds:
            heads = flow.store.due_heads(flow.access.client_id, now, kinds)
            for kind in kinds:
                if kind not in heads:
                    self.waiting.pop(kind, None)
            if not heads:
                break
            for kind in self._order(heads, now):
                expired = kind == "VERIFY" and heads[kind][1] <= now
                channel = "POST" if kind == "POST" else "GET"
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
                    future = self.pool.submit(self._execute, lease, permit)
                    self.active[future] = lease
                    permit = None  # Ownership passed to the worker.
                    self.waiting.pop(kind, None)
                    started += 1
                    free -= 1
                    if not free:
                        kinds = []
                except InvalidTask as exc:
                    flow._record_fault(exc.request_id, exc.__cause__ or exc, exc.version, None)
                    kinds.remove(kind)
                finally:
                    if permit is not None:
                        permit.release()
                break
        return started + int(self.results.run_once(now))

    def _execute(self, lease, permit):
        run_leased(self.workflow, self.faults, lease, permit)
