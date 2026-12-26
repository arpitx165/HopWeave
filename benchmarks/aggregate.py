"""Exercise 100,000 HTTPX calls in memory. This is a call count, not a target RPS."""

import argparse
from collections import Counter
from pathlib import Path
from time import perf_counter

import httpx

from hopweave import Monitor


def main(*, sampled=False):
    # Synthetic responses avoid sending traffic to any external API.
    calls = 100_000
    paths = ("/catalog", "/pricing", "/orders", "/shipping")
    counts = Counter()

    def reply(request):
        path = request.url.path
        counts[path] += 1
        status = 503 if counts[path] % 20 == 0 else 200
        return httpx.Response(status, stream=httpx.ByteStream(b"ok"))

    if sampled:
        monitor = Monitor(aggregate=True, sample_rate=0.001, capacity=100, slow_ms=0.05)
        stem = Path("reports/aggregate-100k-sampled")
    else:
        monitor = Monitor(capacity=0, slow_ms=0.05)
        stem = Path("reports/aggregate-100k")
    with (
        monitor.record(stem),
        monitor.client(transport=httpx.MockTransport(reply)) as client,
    ):
        start = perf_counter()
        for i in range(calls):
            path = paths[i % len(paths)]
            with monitor.step(path, service="In-memory mock with simulated 503s"):
                client.get("https://benchmark.invalid" + path)
        elapsed = perf_counter() - start

    report = monitor.snapshot()
    stats = report["metrics"]["latency"]
    retained = len(report["calls"])
    assert retained == report["metrics"]["retained"]
    assert 0 < retained <= 100 if sampled else retained == 0
    assert stats["all"]["count"] == calls
    assert stats["failed"]["count"] == calls // 20
    assert len(stats["operations"]) == len(paths)
    for row in stats["operations"]:
        assert row["all"]["count"] == counts[row["operation"]]
    print(f"{calls:,} in-memory requests in {elapsed:.2f} s ({calls / elapsed:,.0f} calls/s)")
    print(f"Retained traces: {report['metrics']['retained']}")
    print(f"HTML: {stem}.html ({stem.with_suffix('.html').stat().st_size:,} bytes)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sampled",
        action="store_true",
        help="Sample 0.1%% of requests and keep at most 100 traces in a separate report.",
    )
    main(sampled=parser.parse_args().sampled)
