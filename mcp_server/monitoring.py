"""Authenticated process-local monitoring. No broker or database calls in handlers."""
from hmac import compare_digest
from time import time

from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from prometheus_client.exposition import CONTENT_TYPE_LATEST
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from mq.health import Health


class _Metrics:
    def __init__(self, snapshot, now):
        self.data = snapshot
        self.now = now

    def collect(self):
        s = self.data
        states = GaugeMetricFamily("kafka_health", "Current readiness state", labels=["state"])
        for state in ("HEALTHY", "DEGRADED", "UNAVAILABLE"):
            states.add_metric([state], int(state == s.state))
        yield states
        for field in ("running", "database_ok", "authenticated", "storage_ok", "stale",
                      "heartbeat_observable", "last_poll", "last_rebalance", "observed_at",
                      "unique_dlq", "pending", "failed", "oldest_seconds"):
            value = getattr(s, field)
            name = "notice_" + field if field in ("pending", "failed", "oldest_seconds") else field
            yield GaugeMetricFamily("kafka_" + name, field, value=float("nan") if value is None else float(value))
        events = CounterMetricFamily("kafka_events", "Consumer activity", labels=["event"])
        for event, total in s.events.items():
            events.add_metric([event], total)
        yield events
        fields = ("lag", "sampled_at", "paused_seconds", "recovered_at")
        gauges = {key: GaugeMetricFamily("kafka_partition_" + key, key, labels=["partition"])
                  for key in fields}
        paused = GaugeMetricFamily("kafka_partition_paused", "Partition pause state",
                                   labels=["partition", "reason"])
        for number, p in s.partitions.items():
            label = str(number)
            paused.add_metric([label, p.reason or "NONE"], int(p.reason is not None))
            seconds = 0 if p.paused_since is None else max(0, self.now - p.paused_since)
            for key, value in zip(fields, (p.lag, p.sampled_at, seconds, p.recovered_at)):
                gauges[key].add_metric([label], float("nan") if value is None else value)
        yield paused
        yield from gauges.values()


def monitoring_routes(health: Health, token: str) -> list[Route]:
    if not token or not token.isascii() or any(c.isspace() for c in token):
        raise ValueError("Invalid monitoring token")
    expected = ("Bearer " + token).encode()

    def protected(endpoint):
        async def handler(request):
            headers = request.headers.getlist("authorization")
            if len(headers) != 1 or not compare_digest(headers[0].encode(), expected):
                return Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
            response = endpoint()
            response.headers["Cache-Control"] = "no-store"
            return response
        return handler

    def ready():
        state = health.snapshot(time()).state
        return JSONResponse({"state": state}, status_code=503 if state == "UNAVAILABLE" else 200)

    def metrics():
        now = time()
        registry = CollectorRegistry()
        registry.register(_Metrics(health.snapshot(now), now))
        return Response(generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST})

    return [
        Route("/health/live", protected(lambda: JSONResponse({"live": True}))),
        Route("/health/ready", protected(ready)),
        Route("/metrics", protected(metrics)),
    ]
