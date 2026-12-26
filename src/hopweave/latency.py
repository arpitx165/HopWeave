"""Aggregate completed transport calls without retaining request records."""

from __future__ import annotations

import math
from collections import Counter

# 256 logarithmic bins per doubling, from 1 ns through a 64-bit clock's range.
# Allocate counters only for occupied bins. Index zero is reserved for zero time.
_STEPS = 256
_QUANTILES = (("p50_ms", 500), ("p95_ms", 950), ("p99_ms", 990), ("p999_ms", 999))
_GROUPS = ("all", "slow", "failed")
_OTHER = ("__other__", "*", "__other__")


class Distribution:
    def __init__(self):
        self.bins = Counter()
        self.total = 0.0
        self.low = math.inf
        self.high = 0.0

    def add(self, ms, index):
        self.bins[index] += 1
        self.total += ms
        self.low = min(self.low, ms)
        self.high = max(self.high, ms)

    def merge(self, other):
        self.bins.update(other.bins)
        self.total += other.total
        self.low = min(self.low, other.low)
        self.high = max(self.high, other.high)

    def summary(self):
        n = sum(self.bins.values())
        result = dict(
            count=n, mean_ms=self.total / n if n else None, max_ms=self.high if n else None
        )
        # Nearest ranks. A rounded log index estimates values within about 0.14%.
        # Return the observed maximum directly whenever the rank selects the last item.
        items = iter(sorted(self.bins.items()))
        seen = 0
        for key, per_mille in _QUANTILES:
            rank = (n * per_mille + 999) // 1000
            if rank == n:
                result[key] = result["max_ms"]
                continue
            while seen < rank:
                index, count = next(items)
                seen += count
            estimate = (2 ** ((index - 1) / _STEPS) / 1e6) if index else 0.0
            result[key] = min(self.high, max(self.low, estimate))
        return result


class Latencies:
    """One population per stable label tuple, plus one shared overflow group."""

    def __init__(self, limit):
        self.limit = limit
        self.rows = {}

    def observe(self, service, method, operation, ms, slow, failed):
        key = (service, method, operation)
        row = self.rows.get(key)
        if row is None:
            if len(self.rows) >= self.limit:
                key = _OTHER
            if key not in self.rows:
                self.rows[key] = {name: Distribution() for name in _GROUPS}
            row = self.rows[key]
        index = 1 + round(math.log2(ms * 1e6) * _STEPS) if ms else 0
        row["all"].add(ms, index)
        if slow:
            row["slow"].add(ms, index)
        if failed:
            row["failed"].add(ms, index)
        return key

    def copy(self):
        # Hold the monitor lock only for the bounded copies, never for sorting bins.
        rows = {}
        for key, row in self.rows.items():
            rows[key] = {name: Distribution() for name in _GROUPS}
            for name, dist in row.items():
                rows[key][name].merge(dist)
        return rows


def summarize_latency(rows):
    totals = {name: Distribution() for name in _GROUPS}
    operations = []
    for (service, method, operation), row in sorted(rows.items()):
        result = dict(service=service, method=method, operation=operation)
        for name, dist in row.items():
            totals[name].merge(dist)
            result[name] = dist.summary()
        operations.append(result)
    return dict(operations=operations, **{k: v.summary() for k, v in totals.items()})
