"""Bounded trace retention by service, method and declared endpoint."""

import random
import re
from collections import deque
from itertools import chain

from .metrics import FAILURES


class PathRules:
    """Match only declared paths. Never keep the URL or the values of path parameters."""

    def __init__(self, rates):
        self.rates = {}
        self.templates = []
        for path, rate in rates.items():
            if (
                not isinstance(path, str)
                or not path.startswith("/")
                or len(path) > 96
                or not path.isprintable()
                or "?" in path
                or "#" in path
            ):
                raise ValueError("Use a path template without a query string or fragment")
            if not isinstance(rate, (float, int)) or not 0 <= rate <= 1:
                raise ValueError("Path sample rates must be between 0 and 1")
            parts = path.split("/")
            for i, part in enumerate(parts):
                if re.fullmatch(r"\{[a-zA-Z_]\w*\}", part):
                    parts[i] = None
                elif "{" in part or "}" in part:
                    raise ValueError(
                        "Path parameters must occupy a whole segment, e.g. /orders/{id}"
                    )
            if None in parts:
                self.templates.append((parts, path))
            self.rates[path] = rate
        self.templates.sort(key=lambda pair: pair[0].count(None))

    def resolve(self, path):
        if path in self.rates:
            return path
        if self.templates:
            parts = path.split("/")
            for template, label in self.templates:
                if len(parts) == len(template) and all(
                    value == part if part is not None else bool(value)
                    for value, part in zip(parts, template)
                ):
                    return label
        return "request"


class _EndpointSamples:
    """Share one trace budget across endpoint queues, under the monitor lock."""

    def __init__(self, capacity):
        self.capacity = capacity
        self.queues = {}
        self.size = 0

    def __len__(self):
        return self.size

    def __iter__(self):
        return chain.from_iterable(self.queues.values())

    def counts(self):
        return {key: len(queue) for key, queue in self.queues.items()}

    def append(self, span, key):
        if key != (span["service"], span["method"], span["operation"]):
            # Preserve the original labels on the trace, plus its overflow row.
            span["sample_group"] = list(key)
        if self.size == self.capacity:
            # Evict from the largest group. On a tie, replace this path's own
            # oldest sample before taking another endpoint's only trace.
            victim = max(self.queues, key=lambda k: (len(self.queues[k]), k == key))
            queue = self.queues[victim]
            queue.popleft()
            if not queue and victim != key:
                del self.queues[victim]
        else:
            self.size += 1
        if key not in self.queues:
            self.queues[key] = deque()
        self.queues[key].append(span)


class TraceSampler:
    """Select before sending and retain completed calls within one shared budget."""

    def __init__(
        self,
        *,
        aggregate,
        capacity,
        max_operations,
        sample_rate,
        path_sample_rates,
        keep_errors,
        keep_slow,
    ):
        if type(capacity) is not int or capacity < 0:
            raise ValueError("capacity must be a nonnegative integer")
        if sample_rate is None:
            sample_rate = 0.001 if aggregate else 1.0
        if not 0 <= sample_rate <= 1:
            raise ValueError("sample_rate must be between 0 and 1")
        if path_sample_rates and not aggregate and capacity:
            raise ValueError("Use aggregate=True to sample by endpoint")
        self.aggregate = aggregate or capacity == 0
        self.capacity = capacity
        self.rate = sample_rate
        self.rules = PathRules(path_sample_rates or {})
        self.max_operations = max_operations
        self.seen = set()
        self.keep_errors = not aggregate if keep_errors is None else keep_errors
        self.keep_slow = not aggregate if keep_slow is None else keep_slow
        self.spans = _EndpointSamples(capacity) if self.aggregate else deque(maxlen=capacity)
        self.evicted = self.skipped = 0

    def operation(self, label, url):
        if label is not None:
            return label
        return self.rules.resolve(url.path) if self.rules.rates else "request"

    @staticmethod
    def _draw(rate):
        return bool(rate and (rate == 1 or random.random() < rate))

    def run_choice(self, override):
        # Defer aggregate decisions until the endpoint is known.
        if override is not None:
            return bool(override)
        return None if self.aggregate else self._draw(self.rate)

    def select(self, call):
        if not self.capacity:
            return False
        if call.scope.sampled is not None:
            return call.scope.sampled
        if not self.aggregate or not call.operation.startswith("/"):
            return self._draw(self.rate)

        rate = self.rules.rates.get(call.operation, self.rate)
        key = (call.service, call.method, call.operation)
        selected = self._draw(rate)
        if rate and len(self.seen) < self.max_operations and key not in self.seen:
            self.seen.add(key)
            return True
        return selected

    def should_retain(self, sampled, slow, outcome):
        return self.capacity and (
            sampled or (slow and self.keep_slow) or (self.keep_errors and outcome in FAILURES)
        )

    def finish(self, span, group):
        if span is None:
            self.skipped += 1
            return
        self.evicted += int(len(self.spans) == self.capacity)
        if self.aggregate:
            self.spans.append(span, group)
        else:
            self.spans.append(span)

    def counters(self):
        return dict(retained=len(self.spans), evicted=self.evicted, skipped=self.skipped)

    def counts(self):
        if self.aggregate and self.capacity:
            return self.spans.counts()
        return None

    def describe(self, rows, retained):
        """Assemble metadata from frozen counts after releasing the monitor lock."""
        endpoints = []
        for row in rows:
            key = (row["service"], row["method"], row["operation"])
            rate = self.rules.rates.get(row["operation"], self.rate)
            endpoints.append(
                dict(
                    service=row["service"],
                    method=row["method"],
                    operation=row["operation"],
                    retained=retained.get(key, 0),
                    sample_rate=None if row["method"] == "*" else rate,
                )
            )
        return dict(
            by_endpoint=endpoints,
            capacity=self.capacity,
            sample_rate=self.rate,
            keep_errors=self.keep_errors,
            keep_slow=self.keep_slow,
        )
