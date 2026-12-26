"""Fixed service counters and optional latency distributions.

The monitor owns synchronization. Updates consume the measured values immediately
without keeping references to requests, responses or individual transport calls.
"""

from bisect import bisect_left
from dataclasses import dataclass, field

from .connections import reuse_percent
from .latency import Latencies

# Inclusive upper bounds, in milliseconds. One overflow bucket.
BOUNDS = (1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000)
CATEGORIES = (
    "ok",
    "redirect",
    "client_error",
    "server_error",
    "timeout",
    "error",
    "cancelled",
    "partial",
)
FAILURES = frozenset({"client_error", "server_error", "timeout", "error", "cancelled"})


@dataclass
class _Service:
    counts: dict = field(default_factory=lambda: dict.fromkeys(CATEGORIES, 0))
    buckets: list = field(default_factory=lambda: [0] * (len(BOUNDS) + 1))
    total_ms: float = 0
    max_ms: float = 0
    received: int = 0
    slow: int = 0
    statuses: dict = field(default_factory=dict)
    connection_uses: dict = field(default_factory=lambda: dict(first_seen=0, reused=0, unknown=0))
    pool_timeouts: int = 0

    def record(self, elapsed, outcome, status, received, slow, connection_use, pool_timeout):
        self.connection_uses[connection_use] += 1
        self.pool_timeouts += int(pool_timeout)
        self.counts[outcome] += 1
        self.buckets[bisect_left(BOUNDS, elapsed)] += 1
        self.total_ms += elapsed
        self.max_ms = max(self.max_ms, elapsed)
        self.received += received
        self.slow += slow
        if status is not None:
            self.statuses[status] = self.statuses.get(status, 0) + 1

    def snapshot(self, service):
        return dict(
            service=service,
            count=sum(self.counts.values()),
            outcomes=self.counts.copy(),
            statuses={str(k): v for k, v in self.statuses.items()},
            duration_ms=round(self.total_ms, 4),
            max_ms=round(self.max_ms, 4),
            received_bytes=self.received,
            slow=self.slow,
            connection_uses=self.connection_uses.copy(),
            reuse_percent=reuse_percent(
                self.connection_uses["first_seen"], self.connection_uses["reused"]
            ),
            pool_timeouts=self.pool_timeouts,
            buckets=self.buckets.copy(),
        )


class Metrics:
    """Count every transport call, independently of trace selection."""

    def __init__(self, max_services, max_operations, aggregate):
        self.max_services = max_services
        self.services = {}
        self.latency = Latencies(max_operations) if aggregate else None
        self.started = self.in_flight = self.peak = 0

    def begin(self):
        self.started += 1
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        return self.started

    def finish(self, call, elapsed, outcome, slow, pool_timeout):
        self.in_flight -= 1
        service = call.service
        if service not in self.services:
            if len(self.services) >= self.max_services:
                service = "__other__"
            if service not in self.services:
                self.services[service] = _Service()
        self.services[service].record(
            elapsed, outcome, call.status, call.received, slow, call.connection_use, pool_timeout
        )
        if self.latency is not None:
            # The trace budget must use exactly the same overflow key as the report row.
            return self.latency.observe(
                service, call.method, call.operation, elapsed, slow, outcome in FAILURES
            )
        return None

    def counters(self):
        return dict(
            started=self.started,
            finished=self.started - self.in_flight,
            in_flight=self.in_flight,
            peak_in_flight=self.peak,
            bucket_bounds_ms=list(BOUNDS),
            services=[m.snapshot(s) for s, m in self.services.items()],
        )
