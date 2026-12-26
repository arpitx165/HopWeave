"""Per-process, bounded metrics and an opt-in span ring."""

from __future__ import annotations

import json
import math
import random
import threading
from bisect import bisect_left
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter_ns
from typing import Any, Iterator, Mapping
from uuid import uuid4

import httpx

from .connections import ConnectionTracker, reuse_percent, summarize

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
HEADERS = {
    "retry-after",
    "x-request-id",
    "content-type",
    "content-length",
    "x-ratelimit-remaining",
    "x-ratelimit-reset",
    "server-timing",
}
METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "CONNECT", "TRACE"}


def label(s: str) -> str:
    if not isinstance(s, str) or not s.strip() or len(s) > 96 or not s.isprintable():
        raise ValueError("Labels must contain 1–96 printable characters")
    return s.strip()


@dataclass(frozen=True)
class Scope:
    run: str = "default"
    name: str = "Unscoped"
    operation: str = "request"
    service: str = ""
    attempt: int = 1
    sampled: bool | None = None
    retry_group: str = ""


@dataclass
class _Metric:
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


class Monitor:
    """Share one monitor across threads and asyncio tasks. No network or file I/O on capture.

    Use static, non-sensitive names in hosts, run and step. Only host aliases are stored.
    Sampling is per run inside run(), otherwise per transport call. Unsampled errors/slow
    calls can retain a summary, but cannot retroactively capture trace events.
    """

    def __init__(
        self,
        *,
        capacity: int = 512,
        sample_rate: float = 1.0,
        max_services: int = 32,
        max_tracked_connections: int = 1024,
        slow_ms: float = 500,
        keep_errors: bool = True,
        keep_slow: bool = True,
        hosts: Mapping[str, str] | None = None,
        response_headers=(),
    ):
        if (
            type(capacity) is not int
            or capacity < 0
            or type(max_services) is not int
            or max_services < 1
        ):
            raise ValueError("capacity must be >= 0 and max_services >= 1")
        if not 0 <= sample_rate <= 1 or not math.isfinite(slow_ms) or slow_ms <= 0:
            raise ValueError("sample_rate must be 0..1 and slow_ms finite and positive")
        self._connections = ConnectionTracker(max_tracked_connections)
        self._capacity = capacity
        self._sample_rate = sample_rate
        self._slow_ms = slow_ms
        self._max_services = max_services
        self._keep_errors = keep_errors
        self._keep_slow = keep_slow
        self._headers = frozenset(h.lower() for h in response_headers)
        if self._headers - HEADERS:
            raise ValueError(
                "Unsupported response header. Use the documented metadata allowlist."
            )
        self._hosts = {host.lower(): label(alias) for host, alias in (hosts or {}).items()}
        self._lock = threading.Lock()
        self._spans = deque(maxlen=capacity)
        self._scope = ContextVar("hopweave", default=Scope())
        self._series = {}
        self._in_flight = self._peak = self._started = self._evicted = self._skipped = 0
        self._start = perf_counter_ns()
        self._when = datetime.now(timezone.utc).isoformat()

    def _sample(self):
        return bool(
            self._capacity
            and (
                self._sample_rate == 1
                or (self._sample_rate and random.random() < self._sample_rate)
            )
        )

    @contextmanager
    def run(self, name: str, *, sample: bool | None = None) -> Iterator[str]:
        """Group concurrent calls. Yields an opaque run ID, never forwarded on the wire."""
        run_id = uuid4().hex
        token = self._scope.set(
            Scope(
                run=run_id,
                name=label(name),
                sampled=self._sample() if sample is None else bool(sample),
            )
        )
        try:
            yield run_id
        finally:
            self._scope.reset(token)

    @contextmanager
    def step(
        self, operation: str, *, service: str = "", attempt: int = 1, retry_group: str = ""
    ) -> Iterator[None]:
        """Add trusted labels. attempt refers to a caller-managed retry."""
        if type(attempt) is not int or not 1 <= attempt <= 1_000_000:
            raise ValueError("attempt must be an integer from 1 to 1000000")
        s = self._scope.get()
        token = self._scope.set(
            Scope(
                s.run,
                s.name,
                label(operation),
                label(service) if service else "",
                attempt,
                s.sampled,
                label(retry_group) if retry_group else "",
            )
        )
        try:
            yield
        finally:
            self._scope.reset(token)

    def _begin(self):
        with self._lock:
            self._in_flight += 1
            self._started += 1
            self._peak = max(self._peak, self._in_flight)
            return self._started

    def _end(
        self, service, elapsed, outcome, status, received, span, connection_use, pool_timeout
    ):
        with self._lock:
            self._in_flight -= 1
            if service not in self._series:
                if len(self._series) >= self._max_services:
                    service = "__other__"
                if service not in self._series:
                    self._series[service] = _Metric()
            self._series[service].record(
                elapsed,
                outcome,
                status,
                received,
                elapsed >= self._slow_ms,
                connection_use,
                pool_timeout,
            )
            if span is not None:
                self._evicted += int(len(self._spans) == self._capacity)
                self._spans.append(span)
            else:
                self._skipped += 1

    def metrics(self) -> dict:
        """Return a coherent copy of counters since construction."""
        with self._lock:
            return self._metrics()

    def _metrics(self):
        return dict(
            started=self._started,
            finished=self._started - self._in_flight,
            in_flight=self._in_flight,
            peak_in_flight=self._peak,
            retained=len(self._spans),
            evicted=self._evicted,
            skipped=self._skipped,
            bucket_bounds_ms=list(BOUNDS),
            services=[m.snapshot(s) for s, m in self._series.items()],
        )

    def snapshot(self) -> dict:
        """Export complete metrics and the retained, completed calls in start order."""
        import copy

        from .report import findings

        with self._lock:
            metrics = self._metrics()
            spans = list(self._spans)
        spans.sort(key=lambda s: s["id"])
        return dict(
            schema="hopweave/1",
            started_at=self._when,
            slow_ms=self._slow_ms,
            metrics=metrics,
            calls=copy.deepcopy(spans),
            findings=findings(spans),
            connections=summarize(spans),
        )

    def save(self, stem) -> tuple[Path, Path]:
        """Write a JSON document and an offline HTML report. Call outside the hot path."""
        return self._write_snapshot(stem, self.snapshot())

    @staticmethod
    def _write_snapshot(stem, snap):
        from .report import render

        stem = Path(stem)
        stem.parent.mkdir(parents=True, exist_ok=True)
        raw, view = Path(str(stem) + ".json"), Path(str(stem) + ".html")
        raw.write_text(
            json.dumps(snap, indent=2, ensure_ascii=True, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        view.write_text(render(snap), encoding="utf-8")
        return raw, view

    @contextmanager
    def record(self, stem, *, baseline=None, max_slowdown_ms=None, check=False):
        """Save on context exit, even on an exception. Use a fresh monitor per scenario.

        A baseline adds a second pair of files suffixed -diff. The optional check
        verifies the comparison after writing. Application exceptions take precedence.
        """
        from .compare import compare

        if baseline is None and (check or max_slowdown_ms is not None):
            raise ValueError("A comparison requires a baseline")
        if baseline is not None and not isinstance(baseline, dict):
            outputs = {
                Path(str(stem) + suffix).resolve()
                for suffix in (".json", ".html", "-diff.json", "-diff.html")
            }
            if Path(baseline).resolve() in outputs:
                raise ValueError("Use an output path different from the baseline")
        original = None
        try:
            yield self
        except BaseException as exc:
            original = exc
            raise
        finally:
            try:
                snapshot = self.snapshot()
                self._write_snapshot(stem, snapshot)
                if baseline is not None:
                    diff = compare(baseline, snapshot, max_slowdown_ms=max_slowdown_ms)
                    diff.save(str(stem) + "-diff")
                    if check and original is None:
                        diff.assert_no_regressions()
            except Exception as report_error:
                if original is None:
                    raise
                if hasattr(original, "add_note"):
                    original.add_note("Hopweave report failed: " + type(report_error).__name__)

    def assert_healthy(self, *, max_errors: int = 0, max_slow: int | None = None):
        """Test gate over all completed traffic, independent of trace sampling."""
        totals = self.metrics()
        bad = sum(
            sum(
                s["outcomes"][v]
                for v in ("client_error", "server_error", "timeout", "error", "cancelled")
            )
            for s in totals["services"]
        )
        slow = sum(s["slow"] for s in totals["services"])
        if totals["in_flight"] or bad > max_errors or (max_slow is not None and slow > max_slow):
            raise AssertionError(
                f"Hopweave: {bad} errors, {slow} slow, {totals['in_flight']} unfinished"
            )

    def prometheus(self) -> str:
        """Render Prometheus text format for a private metrics endpoint."""
        from .report import exposition

        return exposition(self.metrics())

    def client(self, **options: Any) -> httpx.Client:
        """Construct a pooled sync client. Supply at most one transport or its options."""
        from .transport import Transport

        return httpx.Client(transport=Transport(self, _inner(options, False)), **options)

    def async_client(self, **options: Any) -> httpx.AsyncClient:
        """Construct a pooled async client. Reuse this across requests in one event loop."""
        from .transport import AsyncTransport

        return httpx.AsyncClient(transport=AsyncTransport(self, _inner(options, True)), **options)


def _inner(options, is_async):
    # Client-level proxy mounts would silently bypass our outer transport.
    if "mounts" in options:
        raise ValueError("Wrap each mount in Transport or AsyncTransport explicitly")
    transport = options.pop("transport", None)
    opts = {
        key: options.pop(key)
        for key in (
            "limits",
            "verify",
            "cert",
            "proxy",
            "http1",
            "http2",
            "retries",
            "uds",
            "local_address",
            "socket_options",
        )
        if key in options
    }
    if transport is not None:
        if opts:
            raise ValueError("Configure transport options on your supplied transport")
        return transport
    opts["trust_env"] = options.get("trust_env", True)
    return (httpx.AsyncHTTPTransport if is_async else httpx.HTTPTransport)(**opts)
