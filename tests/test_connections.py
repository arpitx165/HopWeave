import gc
import json
import weakref
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from hopweave import Monitor
from hopweave.connections import ConnectionTracker


class Stream:
    def __eq__(self, other):
        return True


def test_weak_identity_limit_cleanup():
    with pytest.raises(ValueError):
        Monitor(max_tracked_connections=-1)
    tracker = ConnectionTracker(1)
    a, b = Stream(), Stream()
    ref = weakref.ref(a)
    assert tracker.observe(a) == ("C1", 1, 0.0)
    assert tracker.observe(b) is None
    assert tracker.observe(a)[:2] == ("C1", 2)
    del a
    gc.collect()
    assert ref() is None
    assert tracker.observe(b) == ("C2", 1, 0.0)
    assert ConnectionTracker(0).observe(b) is None


def test_thread_safe_reuse():
    tracker = ConnectionTracker(2)
    stream = Stream()
    with ThreadPoolExecutor(max_workers=8) as pool:
        entries = list(pool.map(tracker.observe, [stream] * 128))
    assert {e[0] for e in entries} == {"C1"}
    assert sorted(e[1] for e in entries) == list(range(1, 129))


@pytest.mark.parametrize("stream", [None, 42, object()])
def test_no_identity_is_unknown(stream):
    m = Monitor()

    def get(r):
        return httpx.Response(200, extensions={"network_stream": stream})

    with m.client(transport=httpx.MockTransport(get)) as c:
        c.get("https://test.invalid")
    s = m.snapshot()
    assert s["connections"][0]["reuse_percent"] is None
    assert s["calls"][0]["connection_use"] == "unknown"
    assert s["metrics"]["services"][0]["connection_uses"]["unknown"] == 1


def test_sampling_independent_no_identity_in_prometheus():
    m = Monitor(capacity=0)
    stream = Stream()
    with m.client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, extensions={"network_stream": stream})
        )
    ) as c:
        for _ in range(4):
            c.get("https://private.invalid?private=secret")
    s = m.snapshot()
    assert not s["calls"] and not s["connections"]
    stats = m.metrics()["services"][0]
    assert stats["connection_uses"] == {"first_seen": 1, "reused": 3, "unknown": 0}
    assert stats["reuse_percent"] == 75
    text = m.prometheus()
    assert 'state="reused"} 3' in text and "C1" not in text
    assert "private" not in text + json.dumps(s)
    parser = pytest.importorskip("prometheus_client.parser")
    assert list(parser.text_string_to_metric_families(text))


def test_failed_before_headers_is_unknown_not_pool_reuse():
    def timeout(req):
        raise httpx.PoolTimeout("local")

    m = Monitor()
    with m.client(transport=httpx.MockTransport(timeout)) as c:
        with pytest.raises(httpx.PoolTimeout):
            c.get("https://private.invalid")
    s = m.snapshot()
    assert s["connections"][0]["pool_timeouts"] == 1
    assert s["metrics"]["services"][0]["pool_timeouts"] == 1
    assert s["calls"][0]["connection_id"] is None
    assert s["connections"][0]["unknown"] == 1


def test_tracking_across_runs_does_not_reveal_addresses():
    token = Stream()

    def handle(r):
        return httpx.Response(
            200,
            headers={"connection": "Keep-Alive, Close", "set-cookie": "private-value"},
            extensions={"network_stream": token, "http_version": b"HTTP/1.1"},
        )

    m = Monitor()
    with m.client(transport=httpx.MockTransport(handle)) as c:
        for name in ["a", "b"]:
            with m.run(name):
                c.get("https://127.0.0.1:55000", headers={"Connection": "close"})
    data = m.snapshot()
    a, b = data["calls"]
    assert a["close_requested_by"] == b["close_requested_by"] == "both"
    assert a["connection_id"] == b["connection_id"] == "C1"
    assert b["connection_ordinal"] == 2
    assert b["connection_age_ms"] >= 0
    assert len(data["connections"]) == 2
    assert data["connections"][1]["reuse_percent"] == 100
    assert all(
        k not in json.dumps(data) for k in ["127.0.0.1", "55000", "private-value", str(id(token))]
    )
