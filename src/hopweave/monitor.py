"""Coordinate HTTPX clients, run context and consistent process-local snapshots."""

from __future__ import annotations

import copy
import math
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter_ns
from typing import Any, Iterator, Mapping
from uuid import uuid4

import httpx

from .connections import ConnectionTracker, summarize
from .latency import summarize_latency
from .metrics import FAILURES, Metrics
from .report import exposition, findings, write_report
from .sampling import TraceSampler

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
    operation: str | None = None
    service: str = ""
    attempt: int = 1
    sampled: bool | None = None
    retry_group: str = ""


class Monitor:
    """Share one monitor across threads and asyncio tasks. No network or file I/O on capture.

    Use static, non-sensitive names in hosts, run and step. Only host aliases are stored.
    Set capacity=0 for aggregate latency with no retained traces. With aggregate=True
    and positive capacity, sample individual calls for the aggregate report. A run's
    explicit sample override always takes precedence when capacity permits it.
    """

    def __init__(
        self,
        *,
        capacity: int = 512,
        sample_rate: float | None = None,
        path_sample_rates: Mapping[str, float] | None = None,
        aggregate: bool = False,
        max_services: int = 32,
        max_operations: int = 64,
        max_tracked_connections: int = 1024,
        slow_ms: float = 500,
        keep_errors: bool | None = None,
        keep_slow: bool | None = None,
        hosts: Mapping[str, str] | None = None,
        response_headers=(),
    ):
        if type(max_services) is not int or max_services < 1:
            raise ValueError("max_services must be a positive integer")
        if type(max_operations) is not int or max_operations < 1:
            raise ValueError("max_operations must be a positive integer")
        if type(aggregate) is not bool:
            raise ValueError("aggregate must be a boolean")
        if not math.isfinite(slow_ms) or slow_ms <= 0:
            raise ValueError("slow_ms must be finite and positive")

        self._sampling = TraceSampler(
            aggregate=aggregate,
            capacity=capacity,
            max_operations=max_operations,
            sample_rate=sample_rate,
            path_sample_rates=path_sample_rates,
            keep_errors=keep_errors,
            keep_slow=keep_slow,
        )
        self._stats = Metrics(max_services, max_operations, self._sampling.aggregate)
        self._connections = ConnectionTracker(max_tracked_connections)
        self._slow_ms = slow_ms
        self._headers = frozenset(h.lower() for h in response_headers)
        if self._headers - HEADERS:
            raise ValueError(
                "Unsupported response header. Use the documented metadata allowlist."
            )
        self._hosts = {host.lower(): label(alias) for host, alias in (hosts or {}).items()}
        self._lock = threading.Lock()
        self._scope = ContextVar("hopweave", default=Scope())
        self._start = perf_counter_ns()
        self._when = datetime.now(timezone.utc).isoformat()

    @contextmanager
    def run(self, name: str, *, sample: bool | None = None) -> Iterator[str]:
        """Group concurrent calls. Yields an opaque run ID, never forwarded on the wire."""
        run_id = uuid4().hex
        token = self._scope.set(
            Scope(
                run=run_id,
                name=label(name),
                sampled=self._sampling.run_choice(sample),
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

    def _begin(self, call):
        with self._lock:
            return self._stats.begin(), self._sampling.select(call)

    def _end(self, call, elapsed, outcome, slow, pool_timeout, span):
        with self._lock:
            group = self._stats.finish(call, elapsed, outcome, slow, pool_timeout)
            self._sampling.finish(span, group)

    def _counters(self):
        # Called under the monitor lock. Gates and Prometheus need only these counters.
        return {**self._stats.counters(), **self._sampling.counters()}

    def metrics(self) -> dict:
        """Return a coherent copy of counters since construction."""
        return self._capture(include_spans=False)[0]

    def _capture(self, *, include_spans):
        with self._lock:
            metrics = self._counters()
            latency = self._stats.latency
            rows = latency.copy() if latency is not None else None
            counts = self._sampling.counts()
            spans = list(self._sampling.spans) if include_spans else []

        # Bin sorting, trace copying and rendering must never stall active requests.
        if rows is not None:
            metrics["latency"] = summarize_latency(rows)
            if counts is not None:
                metrics["trace_sampling"] = self._sampling.describe(
                    metrics["latency"]["operations"], counts
                )
        return metrics, spans

    def snapshot(self) -> dict:
        """Export complete metrics and the retained, completed calls in start order."""
        metrics, spans = self._capture(include_spans=True)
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
        return write_report(stem, self.snapshot())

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
                write_report(stem, snapshot)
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
        with self._lock:
            totals = self._counters()
        bad = sum(s["outcomes"][v] for s in totals["services"] for v in FAILURES)
        slow = sum(s["slow"] for s in totals["services"])
        if totals["in_flight"] or bad > max_errors or (max_slow is not None and slow > max_slow):
            raise AssertionError(
                f"Hopweave: {bad} errors, {slow} slow, {totals['in_flight']} unfinished"
            )

    def prometheus(self) -> str:
        """Render Prometheus text format for a private metrics endpoint."""
        with self._lock:
            counters = self._counters()
        return exposition(counters)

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
