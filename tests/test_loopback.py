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


def test_content_length_interruption_after_200():
    from hopweave import compare

    with loopback() as (url, verify):
        m = Monitor()
        with m.client(base_url=url, trust_env=False, verify=verify) as c:
            with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
                c.get("/truncated")
            assert c.get("/ping").status_code == 200
        ok = Monitor()
        with ok.client(base_url=url, trust_env=False, verify=verify) as c:
            assert c.get("/compose").status_code == 200
            assert c.get("/ping").status_code == 200
    first, second = m.snapshot()["calls"]
    assert first["partial"] and first["status"] == 200
    assert 0 < first["received_bytes"] < first["declared_response_bytes"]
    assert second["outcome"] == "ok"
    assert m.metrics()["in_flight"] == 0
    assert m.snapshot()["findings"][0]["title"] == "Response body interrupted"
    assert compare(ok.snapshot(), m.snapshot()).verdict == "regression"


@pytest.mark.parametrize("tls", [False, True])
def test_stream_identity_and_explicit_close(tls):
    m = Monitor()
    with loopback(tls) as (url, verify), m.run("reuse"):
        for label, path, reuse in [("keep", "/ping", True), ("close", "/close", False)]:
            with (
                m.step("fetch", service=label),
                m.client(base_url=url, verify=verify, trust_env=False) as c,
            ):
                for _ in range(4):
                    c.get(path).raise_for_status()
        with m.step("fetch", service="many"):
            for _ in range(4):
                with m.client(base_url=url, verify=verify, trust_env=False) as c:
                    c.get("/ping")
    data = m.snapshot()
    shared, closed, fresh = data["connections"]
    assert shared["reused"] == 3 and shared["reuse_percent"] == 75
    assert shared["distinct_streams"] == 1 and shared["transports"] == 1
    assert closed["distinct_streams"] == 4 and closed["response_close_requests"] == 4
    assert closed["transports"] == 1 and closed["reused"] == 0
    assert fresh["transports"] == 4 and fresh["first_seen"] == 4
    assert shared["observed_tls_handshakes"] == int(tls)
    assert closed["observed_tls_handshakes"] == fresh["observed_tls_handshakes"] == 4 * int(tls)
    assert [c["connection_ordinal"] for c in data["calls"][:4]] == [1, 2, 3, 4]
    assert "transport" in fresh["next_check"] and "closure" in closed["next_check"]


def test_async_https_reuse():
    async def run(url, verify):
        m = Monitor()
        async with m.async_client(base_url=url, verify=verify, trust_env=False) as c:
            for _ in range(3):
                await c.get("/ping")
        stats = m.snapshot()["connections"][0]
        assert stats["first_seen"] == 1 and stats["reused"] == 2
        assert stats["observed_tls_handshakes"] == 1

    with loopback() as (url, verify):
        asyncio.run(run(url, verify))


def test_real_http2_streams_share_one_connection(tmp_path):
    pytest.importorskip("h2")
    from h2.config import H2Configuration
    from h2.connection import H2Connection
    from h2.events import StreamEnded
    from examples.demo import tls_contexts

    async def run():
        tls, verify = tls_contexts(tmp_path)
        tls.set_alpn_protocols(["h2"])
        sessions = []

        async def respond(reader, writer):
            sessions.append(1)
            h2 = H2Connection(config=H2Configuration(client_side=False))
            h2.initiate_connection()
            pending = []
            try:
                writer.write(h2.data_to_send())
                await writer.drain()
                while payload := await reader.read(65536):
                    for event in h2.receive_data(payload):
                        if isinstance(event, StreamEnded):
                            pending.append(event.stream_id)
                    if len(pending) == 2:
                        for stream_id in reversed(pending):
                            h2.send_headers(
                                stream_id, [(":status", "200"), ("content-length", "2")]
                            )
                            h2.send_data(stream_id, b"ok", end_stream=True)
                        pending.clear()
                    writer.write(h2.data_to_send())
                    await writer.drain()
            finally:
                writer.close()

        server = await asyncio.start_server(respond, "127.0.0.1", 0, ssl=tls)
        port = server.sockets[0].getsockname()[1]
        m = Monitor()
        async with (
            server,
            m.async_client(
                verify=verify,
                trust_env=False,
                http2=True,
                timeout=3,
                limits=httpx.Limits(max_connections=1),
            ) as client,
        ):
            url = f"https://127.0.0.1:{port}/"
            results = await asyncio.gather(client.get(url), client.get(url))
            assert all(r.text == "ok" and r.http_version == "HTTP/2" for r in results)
        assert len(sessions) == 1
        data = m.snapshot()
        assert {c["connection_id"] for c in data["calls"]} == {"C1"}
        assert {c["http2_stream_id"] for c in data["calls"]} == {1, 3}
        assert {c["connection_ordinal"] for c in data["calls"]} == {1, 2}
        assert data["connections"][0]["reused"] == 1
        assert data["metrics"]["peak_in_flight"] == 2

    asyncio.run(run())
