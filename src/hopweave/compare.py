"""Compare two saved monitor snapshots offline, without replaying traffic."""

from __future__ import annotations

import json
import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from statistics import median

from .report import render


def _load(source):
    snap = (
        source
        if isinstance(source, dict)
        else json.loads(Path(source).read_text(encoding="utf-8"))
    )
    if not isinstance(snap, dict) or snap.get("schema") != "hopweave/1":
        raise ValueError("Expected a hopweave/1 JSON snapshot")
    if not isinstance(snap.get("calls"), list) or not isinstance(snap.get("metrics"), dict):
        raise ValueError("Missing calls or metrics")
    return snap


def _coverage(snap):
    metrics = snap["metrics"]
    keys = ("started", "finished", "skipped", "evicted", "in_flight", "retained")
    if any(type(metrics.get(k)) is not int or metrics[k] < 0 for k in keys):
        raise ValueError("Invalid snapshot counters")
    if (
        metrics["started"] != metrics["finished"] + metrics["in_flight"]
        or metrics["finished"] != metrics["retained"] + metrics["skipped"] + metrics["evicted"]
        or metrics["retained"] != len(snap["calls"])
    ):
        raise ValueError("Snapshot counts do not match retained calls")
    return {"started_at": snap.get("started_at"), **{k: metrics[k] for k in keys}}


def _group(snap):
    result = defaultdict(list)
    ids = set()
    for c in snap["calls"]:
        if not isinstance(c, dict) or any(
            not isinstance(c.get(k), str) for k in ("service", "operation", "method", "outcome")
        ):
            raise ValueError("Invalid call labels")
        if type(c.get("id")) is not int or c["id"] in ids:
            raise ValueError("Missing or duplicate call ID")
        ids.add(c["id"])
        duration = c.get("duration_ms")
        if type(duration) not in (int, float) or not math.isfinite(duration) or duration < 0:
            raise ValueError("Invalid call duration")
        result[(c["service"], c["operation"], c["method"])].append(c)
    return result


def _failed(c):
    return c["outcome"] not in ("ok", "redirect") or bool(c.get("partial"))


def _incomplete_success(c):
    status = c.get("status")
    return type(status) is int and 200 <= status < 300 and bool(c.get("partial"))


def _stage(c):
    if _incomplete_success(c) or (c.get("partial") and c.get("error")):
        return "body"
    if c.get("error") == "PoolTimeout":
        return "pool"
    for phase in reversed(c.get("phases", [])):
        if phase.get("failed"):
            return phase["phase"]
    if c.get("status") is None:
        return "before headers"
    if c.get("partial"):
        return "body"
    return "HTTP status" if _failed(c) else "complete"


def _summary(calls):
    if not calls:
        return None
    # An evidence example from each group, never an assumed match by position.
    example = max(calls, key=lambda c: (_incomplete_success(c), _failed(c), c["duration_ms"]))
    fields = (
        "id",
        "status",
        "outcome",
        "partial",
        "error",
        "received_bytes",
        "declared_response_bytes",
        "chunks",
        "duration_ms",
        "headers_ms",
        "first_chunk_ms",
        "last_chunk_ms",
        "attempt",
    )
    evidence = {k: example.get(k) for k in fields}
    evidence["stage"] = _stage(example)
    phase_ms = Counter()
    for item in example.get("phases", []):
        phase_ms[item["phase"]] += item["duration_ms"]
    evidence["phase_ms"] = {k: round(v, 4) for k, v in phase_ms.items()}
    return dict(
        count=len(calls),
        failed=sum(map(_failed, calls)),
        incomplete_2xx=sum(map(_incomplete_success, calls)),
        outcomes=dict(Counter(c["outcome"] for c in calls)),
        statuses=dict(Counter(str(c.get("status") or "none") for c in calls)),
        median_ms=round(median(c["duration_ms"] for c in calls), 4),
        example=evidence,
    )


def _row(key, before, after, threshold, covered):
    a, b = _summary(before), _summary(after)
    delta = round(b["median_ms"] - a["median_ms"], 4) if a and b else None
    flags = []
    if not covered:
        flags.append("limited_coverage")
    else:
        if not b:
            flags.append("missing_operation")
        if not a:
            flags.append("new_operation")
        if b and b["incomplete_2xx"] > (a["incomplete_2xx"] if a else 0):
            flags.append("incomplete_2xx")
        if b and b["failed"] > (a["failed"] if a else 0):
            flags.append("more_failures")
        if delta is not None and threshold is not None and delta > threshold:
            flags.append("slower")
        if a and b:
            if b["failed"] < a["failed"]:
                flags.append("fewer_failures")
            if a["count"] != b["count"]:
                flags.append("call_count_changed")
            if a["statuses"] != b["statuses"]:
                flags.append("status_counts_changed")
            if a["outcomes"] != b["outcomes"]:
                flags.append("outcomes_changed")
    regression = any(
        f in flags for f in ("incomplete_2xx", "more_failures", "slower", "missing_operation")
    )
    next_check = None
    if "incomplete_2xx" in flags:
        err = b["example"]["error"]
        if err == "ReadTimeout":
            next_check = "Check the read timeout and the interval between chunks."
        elif b["example"]["outcome"] == "cancelled":
            next_check = "Check the caller’s cancellation and deadline."
        elif err:
            next_check = "Check upstream and proxy logs for a stream interruption."
        else:
            next_check = "Check whether the caller intended to stop reading early."
    return dict(
        next_check=next_check,
        service=key[0],
        operation=key[1],
        method=key[2],
        baseline=a,
        current=b,
        delta_ms=delta,
        flags=flags,
        regression=regression,
    )


@dataclass
class Comparison:
    """A serializable report and optional CI assertion."""

    data: dict

    @property
    def verdict(self):
        return self.data["verdict"]

    def assert_no_regressions(self):
        if self.verdict == "inconclusive":
            raise AssertionError("Comparison inconclusive. Use complete, non-empty snapshots.")
        if self.verdict == "regression":
            names = [row["operation"] for row in self.data["operations"] if row["regression"]]
            raise AssertionError("Hopweave regressions in " + ", ".join(names))

    def save(self, stem):
        base = Path(stem)
        base.parent.mkdir(parents=True, exist_ok=True)
        raw, html = Path(str(base) + ".json"), Path(str(base) + ".html")
        raw.write_text(json.dumps(self.data, indent=2, allow_nan=False) + "\n", encoding="utf-8")
        html.write_text(render(self.data, "comparison.html"), encoding="utf-8")
        return raw, html


def compare(baseline, current, *, max_slowdown_ms=None):
    """Compare two complete monitor snapshots (dicts or JSON paths).

    Match groups on service, operation and method. Skips, evictions, open calls
    or empty snapshots prevent a verdict, including claims of missing operations.
    """
    if max_slowdown_ms is not None and (
        type(max_slowdown_ms) not in (int, float)
        or not math.isfinite(max_slowdown_ms)
        or max_slowdown_ms < 0
    ):
        raise ValueError("max_slowdown_ms must be finite and nonnegative")
    left, right = _load(baseline), _load(current)
    a, b = _coverage(left), _coverage(right)
    covered = all(m["started"] and m["started"] == m["retained"] for m in (a, b))
    old, new = _group(left), _group(right)
    keys = list(dict.fromkeys([*old, *new]))
    rows = [_row(k, old[k], new[k], max_slowdown_ms, covered) for k in keys]
    rows.sort(
        key=lambda r: (not r["regression"], "incomplete_2xx" not in r["flags"], not r["flags"])
    )
    count = sum(r["regression"] for r in rows)
    verdict = "inconclusive" if not covered else ("regression" if count else "no_regression")
    return Comparison(
        dict(
            schema="hopweave/compare/1",
            verdict=verdict,
            regressions=count,
            max_slowdown_ms=max_slowdown_ms,
            baseline=a,
            current=b,
            operations=rows,
        )
    )
