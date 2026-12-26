import asyncio
import json
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from hopweave import Monitor


def reply(request):
    return httpx.Response(200)


def test_quiet_path_survives_busy_endpoint_and_query_variants(tmp_path):
    monitor = Monitor(
        aggregate=True, capacity=4, sample_rate=0, path_sample_rates={"/order": 1, "/ping": 1}
    )
    with monitor.client(transport=httpx.MockTransport(reply)) as c:
        c.get("https://test.invalid/order?token=private")
        for i in range(1000):
            c.get(f"https://test.invalid/ping?page={i}")
    doc = monitor.snapshot()
    m = doc["metrics"]
    assert m["finished"] == m["latency"]["all"]["count"] == 1001
    assert (m["evicted"], m["retained"], m["skipped"]) == (997, 4, 0)
    assert [c["id"] for c in doc["calls"]] == [1, 999, 1000, 1001]
    assert [(r["operation"], r["retained"]) for r in m["trace_sampling"]["by_endpoint"]] == [
        ("/order", 1),
        ("/ping", 3),
    ]
    raw, html = monitor.save(tmp_path / "summary")
    assert "token=private" not in raw.read_text() + html.read_text()


def test_template_matching_literal_priority_and_disabled_path():
    m = Monitor(
        aggregate=True,
        sample_rate=0,
        path_sample_rates={"/users/{id}": 1, "/users/me": 0, "/health": 0},
    )
    with m.client(transport=httpx.MockTransport(reply)) as c:
        for suffix in [
            "users/privateId?email=private",
            "users/42",
            "users/me",
            "health",
            "unlisted",
        ]:
            c.get("https://test.invalid/" + suffix)
        with m.run("override", sample=False):
            c.get("https://test.invalid/users/1")
        with m.run("force", sample=True):
            c.get("https://test.invalid/health")
    d = m.snapshot()
    assert [r["operation"] for r in d["calls"]] == ["/users/{id}", "/users/{id}", "/health"]
    assert "private" not in json.dumps(d) and "unlisted" not in json.dumps(d)
    assert d["metrics"]["latency"]["all"]["count"] == 7


def test_first_sample_is_scoped_by_service_method_and_template(monkeypatch):
    monkeypatch.setattr("hopweave.sampling.random.random", lambda: 0.99)
    m = Monitor(aggregate=True, capacity=5, sample_rate=0.001)
    with m.client(transport=httpx.MockTransport(reply)) as c:
        for method, service in [("GET", "A"), ("POST", "A"), ("GET", "B")]:
            with m.step("/items/{id}", service=service):
                for _ in range(3):
                    c.request(method, "https://test.invalid/items/private")
    assert [c["id"] for c in m.snapshot()["calls"]] == [1, 4, 7]
    assert m.metrics()["skipped"] == 6


def test_concurrent_retention_and_bounded_overflow():
    m = Monitor(aggregate=True, capacity=4, sample_rate=1, max_operations=2)
    with m.client(transport=httpx.MockTransport(reply)) as c:

        def call(path):
            with m.step(path):
                c.get("https://example.invalid/")

        call("/rare")
        call("/hot")
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(call, ["/hot"] * 60 + [f"/extra{i}" for i in range(40)]))
    snap = m.snapshot()
    counts = snap["metrics"]["trace_sampling"]["by_endpoint"]
    assert len(counts) == 3 and all(row["retained"] >= 1 for row in counts)
    assert sum(r["retained"] for r in counts) == len(snap["calls"]) == 4
    assert len(m._sampling.seen) <= 2
    assert snap["metrics"]["finished"] == 102


def test_async_respects_path_rates_and_zero_capacity():
    async def exercise(capacity):
        m = Monitor(
            aggregate=True,
            capacity=capacity,
            sample_rate=0,
            path_sample_rates={"/ignore": 0, "/keep": 1},
        )
        async with m.async_client(transport=httpx.MockTransport(reply)) as c:
            await asyncio.gather(
                *(c.get("https://test.invalid/" + p) for p in ("ignore", "keep"))
            )
        return m.snapshot()

    assert [c["operation"] for c in asyncio.run(exercise(1))["calls"]] == ["/keep"]
    d = asyncio.run(exercise(0))
    assert not d["calls"] and d["metrics"]["finished"] == 2


@pytest.mark.parametrize(
    "path,rate",
    [
        ("missing", 1),
        ("/x?a", 0),
        ("/x#token", 0),
        ("/x/{x", 0),
        ("/x", 1.1),
        ("/x", -1),
        ("/x", float("nan")),
    ],
)
def test_invalid_path_rules(path, rate):
    with pytest.raises(ValueError):
        Monitor(aggregate=True, path_sample_rates={path: rate})


def test_explicit_request_label_wins_over_path_matching():
    m = Monitor(aggregate=True, sample_rate=0, path_sample_rates={"/orders/{id}": 1})
    with m.client(transport=httpx.MockTransport(reply)) as c:
        with m.step("request", service="Orders"):
            c.get("https://example.invalid/orders/private")
        c.get("https://example.invalid/orders/second")
    data = m.snapshot()
    assert [call["id"] for call in data["calls"]] == [2]
    assert {r["operation"] for r in data["metrics"]["latency"]["operations"]} == {
        "request",
        "/orders/{id}",
    }


def test_overflow_keys_round_trip_in_both_report_formats(tmp_path):
    m = Monitor(aggregate=True, sample_rate=1, max_services=1, max_operations=2)
    with m.client(transport=httpx.MockTransport(reply)) as c:
        for i in range(4):
            with m.step(f"/path{i}", service=f"service{i}"):
                c.get("https://test.invalid")
    raw, html = m.save(tmp_path / "report")
    snapshot = m.snapshot()
    assert json.loads(raw.read_text()) == snapshot
    embedded = html.read_text().split('id="trace">', 1)[1].split("</script>", 1)[0]
    assert json.loads(embedded) == snapshot
    assert snapshot["calls"][1]["sample_group"] == ["__other__", "GET", "/path1"]
    assert snapshot["calls"][2]["sample_group"] == ["__other__", "*", "__other__"]
    assert sorted(
        r["retained"] for r in snapshot["metrics"]["trace_sampling"]["by_endpoint"]
    ) == [1, 1, 2]
