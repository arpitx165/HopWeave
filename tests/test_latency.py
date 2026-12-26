import asyncio
import json
import re
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from hopweave import Monitor
from hopweave.latency import Latencies, summarize_latency


def test_nearest_rank_estimates_and_exact_statistics():
    # Combining per-route percentiles would get the wrong answer for this uneven mix.
    hist = Latencies(2)
    for i in range(1, 100001):
        hist.observe("svc", "GET", "/hot" if i <= 99000 else "/rare", i, i >= 99001, i % 100 == 0)
    data = summarize_latency(hist.copy())
    for key, mean, p99, p999, maximum in (
        ("all", 50000.5, 99000, 99900, 100000),
        ("slow", 99500.5, 99990, 99999, 100000),
        ("failed", 50050, 99000, 99900, 100000),
    ):
        stats = data[key]
        assert stats["mean_ms"] == mean and stats["max_ms"] == maximum
        assert stats["p99_ms"] == pytest.approx(p99, rel=0.0014)
        assert stats["p999_ms"] == pytest.approx(p999, rel=0.0014)
    assert data["operations"][1]["failed"]["count"] == 10
    assert len(hist.rows[("svc", "GET", "/hot")]["all"].bins) < 3000


def test_small_samples_zero_time_and_overflow():
    h = Latencies(1)
    for duration in (0, 0.000001, 0.000002, 90000):
        h.observe("svc", "GET", "/first", duration, False, False)
    snap = h.copy()
    for n in range(1, 10):
        h.observe("svc", "POST", str(n), 777, True, True)
    d = summarize_latency(snap)
    assert d["all"]["count"] == 4
    assert d["all"]["p50_ms"] == 0.000001
    assert d["all"]["p99_ms"] == d["all"]["p999_ms"] == 90000
    assert d["failed"]["mean_ms"] is d["slow"]["max_ms"] is None
    result = summarize_latency(h.copy())
    assert len(result["operations"]) == 2
    overflow = next(r for r in result["operations"] if r["operation"] == "__other__")
    assert overflow["failed"]["count"] == 9
    assert overflow["slow"]["p999_ms"] == 777
    assert result["all"]["count"] == 13


def test_metrics_only_http_and_saved_report(tmp_path):
    name = "/orders/{id}"
    secret = "private-order-number"
    m = Monitor(capacity=0, slow_ms=0.000001)

    def handle(r):
        assert "trace" not in r.extensions
        if r.method == "POST":
            raise httpx.ReadTimeout(secret)
        return httpx.Response(503 if r.url.params else 200, stream=httpx.ByteStream(b"x"))

    with (
        m.client(transport=httpx.MockTransport(handle)) as client,
        m.run("invisible", sample=True),
    ):
        with m.step(name, service="Orders"):
            client.get("https://example.invalid/" + secret)
            client.get("https://example.invalid/?q=" + secret)
            with pytest.raises(httpx.ReadTimeout):
                client.post("https://example.invalid/")
    raw, page = m.save(tmp_path / "agg")
    doc = json.loads(raw.read_text())
    assert doc["calls"] == doc["connections"] == doc["findings"] == []
    assert doc["metrics"]["retained"] == 0
    d = doc["metrics"]["latency"]
    assert d["all"]["count"] == d["slow"]["count"] == 3
    assert d["failed"]["count"] == 2
    get, post = d["operations"]
    assert (get["operation"], get["all"]["count"], get["failed"]["count"]) == (name, 2, 1)
    assert post["method"] == "POST" and post["failed"]["count"] == 1
    html = page.read_text()
    assert secret not in html and "invisible" not in html and "waterfall" not in html
    assert "P99.9" in html and "Max (P100)" in html
    assert json.loads(re.search('id="trace">(.*?)</script>', html).group(1)) == doc
    assert m.metrics()["latency"] == d
    with pytest.raises(AssertionError, match="2 errors"):
        m.assert_healthy()


def test_bounded_concurrent_snapshots():
    m = Monitor(capacity=0, max_operations=2)
    with m.client(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as client:

        def send(i):
            with m.step(str(i), service="svc"):
                client.get("https://test.invalid/")
            if i % 20 == 0:
                stats = m.metrics()
                assert stats["latency"]["all"]["count"] == stats["finished"]

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(send, range(500)))
    s = m.snapshot()
    assert s["metrics"]["skipped"] == s["metrics"]["latency"]["all"]["count"] == 500
    assert len(s["metrics"]["latency"]["operations"]) == 3
    assert s["calls"] == []


def test_empty_and_async(tmp_path):
    m = Monitor(capacity=0)
    assert m.metrics()["latency"]["all"]["mean_ms"] is None
    assert m.metrics()["latency"]["operations"] == []
    m.save(tmp_path / "empty")

    async def run():
        async with m.async_client(
            transport=httpx.MockTransport(lambda r: httpx.Response(404))
        ) as c:
            await c.get("https://example.invalid/private")

    asyncio.run(run())
    row = m.metrics()["latency"]["operations"][0]
    assert row["operation"] == "request" and row["failed"]["count"] == 1
    assert row["slow"]["p99_ms"] is None
    assert "latency" not in Monitor().metrics()
    with pytest.raises(ValueError):
        Monitor(capacity=0, max_operations=0)


def test_sampled_aggregate_keeps_all_observations(monkeypatch, tmp_path):
    # Replay identical durations for both modes. Sampling cannot bias the statistics.
    def run(m):
        clock = iter(t for i in range(1, 11) for t in (0, i * 1000000, i * 1000000))
        monkeypatch.setattr("hopweave.transport.perf_counter_ns", lambda: next(clock))
        statuses = iter([200, 500] * 5)

        def handle(req):
            return httpx.Response(next(statuses), content=b"ok")

        with m.client(transport=httpx.MockTransport(handle)) as c, m.run("test"):
            with m.step("/orders/{id}", service="Orders"):
                for _ in range(10):
                    c.get("https://example.invalid/")
        return m.snapshot()

    rolls = iter([0, 1] * 5)
    monkeypatch.setattr("hopweave.sampling.random.random", lambda: next(rolls))
    m = Monitor(aggregate=True, capacity=2, sample_rate=0.5, slow_ms=6)
    sampled = run(m)
    assert (
        sampled["metrics"]["latency"] == run(Monitor(capacity=0, slow_ms=6))["metrics"]["latency"]
    )
    stats = sampled["metrics"]
    assert stats["latency"]["failed"]["count"] == stats["latency"]["slow"]["count"] == 5
    assert stats["evicted"] == 3 and stats["skipped"] == 5
    assert [c["id"] for c in sampled["calls"]] == [7, 9]
    assert "Trace samples" in m.save(tmp_path / "sample")[1].read_text()


def test_aggregate_defaults_and_explicit_override(monkeypatch):
    m = Monitor(aggregate=True, capacity=2)
    assert m.metrics()["trace_sampling"]["sample_rate"] == 0.001
    monkeypatch.setattr("hopweave.sampling.random.random", lambda: 0.9)
    with m.client(transport=httpx.MockTransport(lambda r: httpx.Response(503))) as c:
        c.get("https://test.invalid/")
        with m.run("force", sample=True):
            c.get("https://test.invalid/")
    assert [c["id"] for c in m.snapshot()["calls"]] == [2]
    assert m.metrics()["latency"]["failed"]["count"] == 2
    with pytest.raises(ValueError):
        Monitor(aggregate="false")


def test_prometheus_and_health_gate_do_not_compute_percentiles(monkeypatch):
    monitor = Monitor(aggregate=True, sample_rate=0)
    with monitor.client(transport=httpx.MockTransport(lambda r: httpx.Response(503))) as c:
        c.get("https://test.invalid/")

    def unexpected_copy(*args):
        pytest.fail("Counter-only reads should skip the endpoint histograms")

    monkeypatch.setattr(Latencies, "copy", unexpected_copy)
    assert 'outcome="server_error"} 1' in monitor.prometheus()
    with pytest.raises(AssertionError, match="1 errors"):
        monitor.assert_healthy()
