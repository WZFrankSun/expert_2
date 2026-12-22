"""Independent result delivery. Sends only saved outcomes and never touches pricing slots."""

from concurrent.futures import ThreadPoolExecutor, wait

from .db.errors import DB_ERRORS

from .workflow_store import InvalidTask


def run_leased(workflow, faults, lease, permit) -> None:
    """Run one claimed step under its channel permit, re-checking the channel's fault state first."""
    try:
        if permit:
            now = workflow._clock()
            permit.probe = False
            if not faults.allow(permit.channel, now):
                if permit.channel == "GET" or not faults.allow(permit.channel, now, probe=True):
                    workflow.store.save_claim(lease, lease.state)
                    return
                permit.probe = True
        workflow._execute(lease, permit)
    finally:
        if permit is not None:
            if getattr(permit, "probe", False):
                faults.release(permit.channel)
            permit.release()


class ResultDispatcher:
    def __init__(self, workflow, limits, faults, *, workers: int = 1):
        if type(workers) is not int or workers < 1:
            raise ValueError("Result workers must be a positive integer")
        self.workflow = workflow
        self.limits = limits
        self.faults = faults
        self.capacity = workers
        self.pool = ThreadPoolExecutor(workers, thread_name_prefix="result")
        self.active = {}

    def reap(self) -> None:
        for future, lease in list(self.active.items()):
            if future.done():
                del self.active[future]
                error = future.exception()
                if isinstance(error, DB_ERRORS):
                    self.faults.observe("DB", "DB_ERROR", self.workflow._clock())
                self.workflow._completed(lease, error)

    def drain(self) -> None:
        if self.active:
            wait(self.active)
        self.reap()

    def close(self) -> None:
        self.pool.shutdown()
        self.reap()

    def run_once(self, now: float) -> bool:
        """Start at most one due delivery. The HTTP call runs in this dispatcher's own pool."""
        self.reap()
        flow = self.workflow
        if flow._result_client is None or len(self.active) >= self.capacity:
            return False
        if not self.faults.allow("RESULT", now) and not self.faults.due("RESULT", now):
            return False
        if not flow.store.due_heads(flow.access.client_id, now, ["DELIVERY"]):
            return False
        permit = self.limits.reserve("RESULT")
        if permit is None:
            return False
        try:
            lease = flow.store.claim_due(flow.access.client_id, now, "DELIVERY")
            if lease is None:
                return False
            self.active[self.pool.submit(run_leased, flow, self.faults, lease, permit)] = lease
            permit = None  # Ownership passed to the worker.
            return True
        except InvalidTask as exc:
            flow._record_fault(exc.request_id, exc.__cause__ or exc, exc.version, None)
            return True
        finally:
            if permit is not None:
                permit.release()
