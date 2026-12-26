"""Bounded, process-local observations of the HTTPX network stream extension."""

from __future__ import annotations

import threading
import weakref
from dataclasses import dataclass
from time import perf_counter_ns


@dataclass
class _Seen:
    reference: weakref.ReferenceType
    token: str
    first_ns: int
    uses: int = 1


class ConnectionTracker:
    """Never retain a socket, or assume a Python object ID is a stable identifier."""

    def __init__(self, limit):
        if type(limit) is not int or limit < 0:
            raise ValueError("max_tracked_connections must be a nonnegative integer")
        self.limit = limit
        self._seen = {}
        self._serial = 0
        self._transports = 0
        self._lock = threading.RLock()

    def transport_id(self):
        with self._lock:
            self._transports += 1
            return f"T{self._transports}"

    def observe(self, stream):
        if stream is None or not self.limit:
            return None
        key = id(stream)
        with self._lock:
            now = perf_counter_ns()
            entry = self._seen.get(key)
            if entry is not None and entry.reference() is stream:
                entry.uses += 1
                return entry.token, entry.uses, round((now - entry.first_ns) / 1e6, 4)
            if len(self._seen) >= self.limit:
                return None
            owner = weakref.ref(self)

            def release(ref):
                tracker = owner()
                if tracker is not None:
                    with tracker._lock:
                        current = tracker._seen.get(key)
                        if current is not None and current.reference is ref:
                            del tracker._seen[key]

            try:
                ref = weakref.ref(stream, release)
            except TypeError:
                return None
            self._serial += 1
            token = f"C{self._serial}"
            self._seen[key] = _Seen(ref, token, now)
            return token, 1, 0.0


def requests_close(headers):
    return "connection" in headers and any(
        value.strip().lower() == "close"
        for value in headers.get_list("connection", split_commas=True)
    )


def reuse_percent(first, reused):
    return round(100 * reused / (first + reused), 1) if first + reused else None


def summarize(calls):
    """Build per-run/service summaries from retained calls for the viewer and agents."""
    grouped = {}
    for c in calls:
        grouped.setdefault((c["run_id"], c["service"]), []).append(c)
    summaries = []
    for (run, service), items in grouped.items():
        first = sum(c["connection_use"] == "first_seen" for c in items)
        reused = sum(c["connection_use"] == "reused" for c in items)
        unknown = len(items) - first - reused
        transports = len({c["transport_id"] for c in items})
        disconnects = sum(c["close_requested_by"] in ("response", "both") for c in items)
        local = sum(c["close_requested_by"] in ("request", "both") for c in items)
        timeouts = sum(c["error"] == "PoolTimeout" for c in items)
        phases = [p for c in items for p in c["phases"] if p["phase"] in ("connect", "tls")]
        successful = [p for p in phases if not p["failed"]]
        tls = sum(p["phase"] == "tls" for p in successful)
        hint = None
        if timeouts:
            hint = (
                "Pool wait timed out. Check open responses, concurrent calls and the pool limit."
            )
        elif disconnects:
            hint = "Response requested closure. Check the server or proxy keep-alive policy."
        elif local:
            hint = "Request asked for closure. Check client headers and keep-alive settings."
        elif first >= 3 and not reused and not unknown:
            if transports == len(items):
                hint = "A different transport handled every call. Check for client creation inside a loop."
            else:
                hint = "No repeated stream observed. Check concurrency, target hosts and idle expiry."
        summaries.append(
            dict(
                run_id=run,
                service=service,
                calls=len(items),
                first_seen=first,
                reused=reused,
                unknown=unknown,
                reuse_percent=reuse_percent(first, reused),
                distinct_streams=len({c["connection_id"] for c in items if c["connection_id"]}),
                transports=transports,
                observed_tls_handshakes=tls,
                observed_setup_ms=round(sum(p["duration_ms"] for p in successful), 4),
                setup_coverage=sum(c["detailed"] and not c["phases_truncated"] for c in items),
                response_close_requests=disconnects,
                request_close_requests=local,
                pool_timeouts=timeouts,
                next_check=hint,
            )
        )
    return summaries
