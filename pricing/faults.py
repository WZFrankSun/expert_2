"""Per-domain protection. Only the reserved recovery request can close a circuit."""
from .fault_store import initial


def classify(status, timeout=False):
    if timeout:
        return "TIMEOUT"
    if status in (401, 403):
        return "AUTH"
    if status == 429:
        return "429"
    if status and 500 <= status < 600:
        return "5XX"
    return "ITEM"


class FaultController:
    def __init__(self, store, policy):
        self.store = store
        self.policy = policy
        self.active = set()
        # A crash during a probe is not a successful sample. Preserve its next due time.
        last = {event["domain"]: event for event in store.events}
        for domain, event in last.items():
            if event["outcome"] == "PROBE" and not store.unsafe:
                store.append(domain, event["at"], "INTERRUPTED", dict(event["state"], successes=0))

    def allow(self, domain: str, now: float, probe: bool = False) -> bool:
        with self.store.lock:
            state = self.store.states[domain]
            if domain == "POST" and not self.store.verified():
                return False
            if self.store.unsafe or (domain != "DB" and self.store.states["DB"]["opened_at"] is not None):
                return False
            if state["opened_at"] is None:
                return not probe
            if not probe or domain in self.active or now < state["next_probe"]:
                return False
            self.active.add(domain)
            self.store.append(domain, now, "PROBE", dict(state, last_probe=now,
                              next_probe=now + self.policy.fault_probe_interval))
            return not self.store.unsafe

    def due(self, domain, now):
        with self.store.lock:
            due = self.store.states[domain]["next_probe"]
            return not self.store.unsafe and domain not in self.active and due is not None and due <= now

    def release(self, domain):
        with self.store.lock:
            self.active.discard(domain)

    def observe(self, domain: str, outcome: str, at: float, *, probe=None) -> None:
        with self.store.lock:
            if self.store.unsafe:
                return
            state = dict(self.store.states[domain])
            opened = state["opened_at"] is not None
            if opened:
                if probe is False or domain not in self.active:
                    return
                self.active.remove(domain)
                state["successes"] = state["successes"] + 1 if outcome == "SUCCESS" else 0
                state["next_probe"] = at + self.policy.fault_probe_interval
                if state["successes"] >= self.policy.fault_recovery_successes:
                    state = dict(initial(), version=state["version"], last_probe=state["last_probe"])
            elif outcome in ("5XX", "TIMEOUT", "AUTH", "DB_ERROR"):
                if outcome != state["outcome"]:
                    state.update(failures=0, first_failure=at)
                state.update(failures=state["failures"]+1, outcome=outcome)
                threshold = {"5XX": self.policy.fault_5xx_threshold,
                             "TIMEOUT": self.policy.fault_timeout_threshold}.get(outcome, 1)
                if state["failures"] >= threshold:
                    state.update(opened_at=at, next_probe=at+self.policy.fault_probe_interval)
            elif state["failures"] or outcome == "429":
                state = dict(initial(), version=state["version"])
            else:
                return
            self.store.append(domain, at, outcome, state)
