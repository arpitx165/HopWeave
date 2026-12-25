"""Live socket tests. The server is in this process and listens on loopback only."""

import asyncio

import httpx
import pytest

from examples.demo import loopback, assistant
from hopweave import Monitor


@pytest.mark.parametrize("tls", [True, False])
def test_pool_and_trace(tls):
    m = Monitor(hosts={"127.0.0.1": "Loopback"})
    events = []
    with loopback(tls) as (url, verify), m.client(verify=verify, trust_env=False, timeout=3) as c:
        r = c.post(
            url + "/echo",
            content=b"1234",
            extensions={"trace": lambda name, info: events.append(name)},
        )
        assert r.status_code == 200
        assert c.get(url + "/ping").json()["ok"]
    first, second = m.snapshot()["calls"]
    phases = [p["phase"] for p in first["phases"]]
    assert "connect" in phases and ("tls" in phases) == tls
    assert "connection.connect_tcp.started" in events
    assert "wait" in phases and "write" in phases and "body" in phases
    assert not {"connect", "tls"}.intersection(p["phase"] for p in second["phases"])
    assert first["declared_request_bytes"] == 4 and first["received_bytes"] == len(r.content)
    assert first["service"] == "Loopback"
    m.assert_healthy()


def test_stream_and_retry_demo():
    m = Monitor(slow_ms=200)
    with loopback() as (url, verify):
        asyncio.run(assistant(m, url, verify))
    data = m.snapshot()
    assert data["metrics"]["peak_in_flight"] == 3
    assert [c["status"] for c in data["calls"]] == [200, 200, 200, 429, 200, 200, 200, 200]
    stream = data["calls"][6]
    assert stream["chunks"] >= 1
    assert stream["duration_ms"] >= stream["first_chunk_ms"] >= stream["headers_ms"]
    assert any(f["kind"] == "retry" and f["recovered"] for f in data["findings"])
    m.assert_healthy(max_errors=1)


def test_timeout_and_pool_saturation():
    m = Monitor()
    with (
        loopback(False) as (url, verify),
        m.client(trust_env=False, limits=httpx.Limits(max_connections=1)) as c,
    ):
        with c.stream("GET", url + "/ping"):
            with pytest.raises(httpx.PoolTimeout):
                c.get(url + "/ping", timeout=httpx.Timeout(2, pool=0.03))
        with pytest.raises(httpx.ReadTimeout):
            c.get(url + "/order", timeout=httpx.Timeout(2, read=0.04))
    assert [c["error"] for c in m.snapshot()["calls"]] == [None, "PoolTimeout", "ReadTimeout"]
    assert m.metrics()["in_flight"] == 0


def test_untrusted_cert():
    m = Monitor()
    with loopback() as (url, _), m.client(trust_env=False) as c:
        with pytest.raises(httpx.ConnectError):
            c.get(url, timeout=2)
    (span,) = m.snapshot()["calls"]
    assert span["outcome"] == "error"
    assert any(p["phase"] == "tls" and p["failed"] for p in span["phases"])


def test_timeout_after_successful_headers():
    from examples.demo import interrupted

    m = Monitor()
    with loopback() as (url, verify):
        interrupted(m, url, verify)
    data = m.snapshot()
    last = data["calls"][-1]
    assert last["status"] == 200 and last["outcome"] == "timeout"
    assert last["duration_ms"] > last["last_chunk_ms"] >= last["first_chunk_ms"]
    assert last["partial"] and last["chunks"] >= 1
    assert any(f.get("since_last_chunk_ms", 0) > 0 for f in data["findings"])
    assert data["metrics"]["in_flight"] == 0
