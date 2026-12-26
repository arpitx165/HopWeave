"""Snapshot rendering. No servers, remote resources, or model calls."""

import json
from importlib.resources import files
from itertools import accumulate
from pathlib import Path

from .metrics import FAILURES


def render(snapshot, template=None):
    if template is None:
        template = "summary.html" if "latency" in snapshot["metrics"] else "viewer.html"
    data = json.dumps(snapshot, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    data = data.replace("<", r"\u003c").replace(">", r"\u003e").replace("&", r"\u0026")
    return (
        files("hopweave")
        .joinpath(template)
        .read_text(encoding="utf-8")
        .replace("__HOP_DATA__", data, 1)
    )


def write_report(stem, snapshot, template=None):
    """Write a standalone HTML view and the matching machine-readable snapshot."""
    base = Path(stem)
    raw, view = Path(str(base) + ".json"), Path(str(base) + ".html")
    html = render(snapshot, template)
    base.parent.mkdir(parents=True, exist_ok=True)
    raw.write_text(json.dumps(snapshot, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    view.write_text(html, encoding="utf-8")
    return raw, view


def _esc(s):
    return s.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def exposition(m):
    """Prometheus text 0.0.4 with bounded service aliases."""
    lines = []

    def family(name, kind, description):
        lines.extend([f"# HELP hopweave_{name} {description}", f"# TYPE hopweave_{name} {kind}"])

    for key, kind in (("in_flight", "gauge"), ("evicted", "counter"), ("skipped", "counter")):
        metric = key if kind == "gauge" else key + "_total"
        family(
            metric,
            kind,
            {
                "in_flight": "Calls awaiting completion or stream closure.",
                "evicted": "Completed traces evicted from the ring.",
                "skipped": "Calls without retained traces.",
            }[key],
        )
        lines.append(f"hopweave_{metric} {m[key]}")
    family("calls_total", "counter", "Finished transport calls including each redirect hop.")
    for s in m["services"]:
        for outcome, n in s["outcomes"].items():
            lines.append(
                'hopweave_calls_total{service="%s",outcome="%s"} %d'
                % (_esc(s["service"]), outcome, n)
            )
    family(
        "connection_uses_total", "counter", "Finished calls by observed network stream identity."
    )
    for s in m["services"]:
        for state, n in s["connection_uses"].items():
            lines.append(
                'hopweave_connection_uses_total{service="%s",state="%s"} %d'
                % (_esc(s["service"]), state, n)
            )
    family(
        "pool_timeouts_total", "counter", "Calls that timed out waiting for a pooled connection."
    )
    for s in m["services"]:
        lines.append(
            'hopweave_pool_timeouts_total{service="%s"} %d'
            % (_esc(s["service"]), s["pool_timeouts"])
        )
    family("received_bytes_total", "counter", "Observed response bytes before content decoding.")
    for s in m["services"]:
        lines.append(
            'hopweave_received_bytes_total{service="%s"} %d'
            % (_esc(s["service"]), s["received_bytes"])
        )
    family(
        "duration_seconds",
        "histogram",
        "Time through stream consumption or close, including consumer delays.",
    )
    bounds = [str(b / 1000) for b in m["bucket_bounds_ms"]] + ["+Inf"]
    for s in m["services"]:
        service = _esc(s["service"])
        for bound, n in zip(bounds, accumulate(s["buckets"])):
            lines.append(
                'hopweave_duration_seconds_bucket{service="%s",le="%s"} %d' % (service, bound, n)
            )
        lines.append('hopweave_duration_seconds_count{service="%s"} %d' % (service, s["count"]))
        lines.append(
            'hopweave_duration_seconds_sum{service="%s"} %.9f'
            % (service, s["duration_ms"] / 1000)
        )
    return "\n".join(lines) + "\n"


def findings(calls):
    """Describe observed facts from retained calls only, without assigning root cause."""
    results = []
    groups = {}
    for c in calls:
        if c["retry_group"]:
            group = (c["run_id"], c["service"], c["operation"], c["retry_group"])
            groups.setdefault(group, []).append(c)
    for c in calls:
        common = {"call_id": c["id"], "run_id": c["run_id"]}
        if c["outcome"] in FAILURES:
            results.append(
                dict(
                    common, kind=c["outcome"], status=c["status"], error=c["error"], **guidance(c)
                )
            )
        if c["partial"]:
            results.append(
                dict(common, kind="partial_response", received_bytes=c["received_bytes"])
            )
        if c["slow"]:
            totals = {}
            for part in c["phases"]:
                key = part["phase"]
                totals[key] = totals.get(key, 0) + part["duration_ms"]
            dominant = max(totals, key=totals.get) if totals else None
            results.append(
                dict(
                    common,
                    kind="slow",
                    duration_ms=c["duration_ms"],
                    largest_observed_phase=dominant,
                    phase_ms=round(totals[dominant], 4) if dominant else None,
                )
            )
    for attempts in groups.values():
        # Match only explicitly grouped, sequential attempts. Multiple hops or
        # repeated attempt numbers make the relationship ambiguous.
        if len({a["attempt"] for a in attempts}) != len(attempts):
            continue
        for first, second in zip(attempts, attempts[1:]):
            end = first["offset_ms"] + first["duration_ms"]
            gap = second["offset_ms"] - end
            if (
                second["attempt"] != first["attempt"] + 1
                or gap < -0.001
                or first["outcome"] in ("ok", "redirect", "partial")
            ):
                continue
            results.append(
                dict(
                    kind="retry",
                    call_id=first["id"],
                    run_id=first["run_id"],
                    next_call_id=second["id"],
                    gap_ms=round(max(0, gap), 4),
                    elapsed_ms=round(max(0, gap) + second["duration_ms"], 4),
                    recovered=second["outcome"] == "ok",
                )
            )
    return results


def guidance(call):
    """Static hints separate follow-up checks from facts."""
    err, status = call["error"], call["status"]
    if err in ("ReadError", "RemoteProtocolError") and call["partial"]:
        return dict(
            title="Response body interrupted",
            next_check="Compare received bytes with the declared length. Check upstream and proxy logs for a stream interruption.",
        )
    if err == "RemoteProtocolError" and status is None:
        return dict(
            title="No valid response headers",
            next_check="Check for a disconnect or an invalid HTTP response before headers arrived.",
        )
    if err == "ReadTimeout" and call["last_chunk_ms"] is not None:
        return dict(
            title="Read timed out during the body",
            next_check="Check the read timeout and how often the provider sends data.",
            since_last_chunk_ms=round(call["duration_ms"] - call["last_chunk_ms"], 4),
        )
    if err:
        title, check = {
            "PoolTimeout": (
                "Connection pool timeout",
                "Check open streams, concurrency and the client's connection limit.",
            ),
            "ConnectTimeout": (
                "Connection timed out",
                "Check endpoint reachability, the proxy and the connect timeout.",
            ),
            "ReadTimeout": (
                "Read timed out",
                "Check the read timeout and when the service last sent data.",
            ),
            "WriteTimeout": (
                "Write timed out",
                "Check upload size, upstream reads and the write timeout.",
            ),
            "ConnectError": (
                "Connection failed",
                "Check host resolution, network reachability and certificate trust.",
            ),
            "Cancelled": (
                "Request cancelled",
                "Check the caller's cancellation scope and deadline.",
            ),
        }.get(err, (err, "Check the failing phase and the application's local exception log."))
    elif status == 429:
        title, check = (
            "Rate limited",
            "Check the service quota, concurrent calls and Retry-After.",
        )
    elif status in (401, 403):
        title, check = (
            "Access denied",
            "Check credential expiry, permissions and the selected environment.",
        )
    elif status and status >= 500:
        title, check = "Server error", "Check upstream logs and request IDs for this time window."
    else:
        title, check = "Request failed", "Check the method, endpoint and expected request format."
    return {"title": title, "next_check": check}
