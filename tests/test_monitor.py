import asyncio
import json
import re
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from hopweave import Monitor


def reply(request):
    return httpx.Response(200, stream=httpx.ByteStream(b"ok"))


def test_request_stream_hook_and_redaction(tmp_path):
    m = Monitor(hosts={"secret.example": "Orders"})
    events = []

    def trace(name, info):
        events.append(name)

    def handle(r):
        assert r.headers["authorization"] == "key_do_not_record"
        assert r.content == b"prompt_do_not_record"
        for event in ("started", "complete"):
            r.extensions["trace"]("http11.receive_response_headers." + event, {"request": r})
        return httpx.Response(
            200,
            headers={"Set-Cookie": "session=secret", "X-Request-ID": "sensitive_id"},
            stream=httpx.ByteStream(b"response_do_not_record"),
        )

    with m.client(transport=httpx.MockTransport(handle)) as client:
        req = client.build_request(
            "POST",
            "https://secret.example/private_path?token=my_token",
            headers={"Authorization": "key_do_not_record"},
            content=iter([b"prompt_", b"do_not_record"]),
            extensions={"trace": trace},
        )
        original = req.stream
        res = client.send(req)
        assert res.content == b"response_do_not_record"
        assert req.stream is original
        assert req.extensions["trace"] is trace
        assert len(events) == 2

    raw, html = m.save(tmp_path / "trace")
    data = json.loads(raw.read_text())
    c = data["calls"][0]
    assert c["service"] == "Orders" and c["phases"][0]["phase"] == "wait"
    assert c["received_bytes"] == len(res.content)
    for s in (raw.read_text(), html.read_text(), m.prometheus()):
        assert all(
            k not in s
            for k in [
                "secret.example",
                "private_path",
                "my_token",
                "do_not_record",
                "sensitive_id",
                "session=secret",
            ]
        )


def test_attempts_across_scopes_and_no_implicit_correlation():
    m = Monitor(response_headers=["Retry-After"])
    statuses = iter([429, 200] * 3)

    def respond(r):
        return httpx.Response(
            next(statuses), headers={"Retry-After": "1", "Set-Cookie": "ignored"}
        )

    with m.client(transport=httpx.MockTransport(respond)) as client:
        for group in ("one", "", "one"):
            with m.run("Service") as rid:
                for attempt in (1, 2):
                    with m.step("fetch", service="Provider", attempt=attempt, retry_group=group):
                        client.get("https://test.invalid")
    snapshot = m.snapshot()
    assert snapshot["calls"][-1]["run_id"] == rid
    assert snapshot["calls"][0]["response_headers"] == {"retry-after": "1"}
    retries = [f for f in snapshot["findings"] if f["kind"] == "retry"]
    assert [(r["call_id"], r["next_call_id"]) for r in retries] == [(1, 2), (5, 6)]
    assert all(r["recovered"] and r["elapsed_ms"] >= r["gap_ms"] for r in retries)
    assert snapshot["findings"][0]["title"] == "Rate limited"
    with pytest.raises(AssertionError, match="3 errors"):
        m.assert_healthy()
    m.assert_healthy(max_errors=3)


def test_html_inert_json(tmp_path):
    untrusted = '</script><script>alert("unsafe")</script>&'
    m = Monitor(response_headers=["x-request-id"])
    with m.client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(400, headers={"X-Request-ID": untrusted})
        )
    ) as client:
        with m.run(untrusted):
            client.get("https://test.invalid")
    js, html = m.save(tmp_path / "file")
    src = html.read_text()
    assert untrusted not in src
    payload = re.search('<script type="application/json" id="trace">(.*?)</script>', src).group(1)
    assert json.loads(payload) == json.loads(js.read_text()) == m.snapshot()
    assert json.loads(payload)["calls"][0]["run"] == untrusted


@pytest.mark.parametrize(
    "kwargs",
    [
        {"capacity": -1},
        {"max_services": 0},
        {"response_headers": ["authorization"]},
        {"response_headers": ["set-cookie"]},
        {"slow_ms": float("nan")},
        {"sample_rate": 1.1},
    ],
)
def test_validation(kwargs):
    with pytest.raises(ValueError):
        Monitor(**kwargs)


def test_no_ambiguous_transport_configuration():
    with pytest.raises(ValueError):
        Monitor().client(mounts={})
    with pytest.raises(ValueError):
        Monitor().async_client(transport=httpx.MockTransport(reply), http2=True)


def test_bounded_under_threads():
    m = Monitor(capacity=7, max_services=3)
    with m.client(transport=httpx.MockTransport(reply)) as client:

        def call(i):
            with m.run("run"), m.step("get", service="Service " + str(i)):
                return client.get("https://example.invalid").status_code

        with ThreadPoolExecutor(max_workers=10) as executor:
            assert list(executor.map(call, range(500))) == [200] * 500
    stats = m.metrics()
    assert stats["evicted"] == 493 and stats["retained"] == 7
    assert stats["in_flight"] == 0 and stats["finished"] == stats["started"] == 500
    assert len(stats["services"]) == 4 and stats["services"][-1]["service"] == "__other__"
    assert sum(sum(s["buckets"]) for s in stats["services"]) == 500
    assert sum(s["received_bytes"] for s in stats["services"]) == 1000
    m.assert_healthy()


def test_sampled_out_errors_still_fail_gate():
    m = Monitor(sample_rate=0, keep_slow=False)

    def handle(r):
        if r.url.path == "/error":
            raise httpx.PoolTimeout("dangerous_sensitive_message")
        return reply(r)

    with m.client(transport=httpx.MockTransport(handle)) as client:
        with m.run("Forced", sample=True):
            client.get("https://test.invalid/")
        client.get("https://test.invalid/")
        with pytest.raises(httpx.PoolTimeout):
            client.get("https://test.invalid/error")
    data = m.snapshot()
    assert "dangerous_sensitive_message" not in str(data)
    assert data["metrics"]["skipped"] == 1
    assert [c["detailed"] for c in data["calls"]] == [True, False]
    assert data["findings"][0]["title"] == "Connection pool timeout"
    with pytest.raises(AssertionError, match="1 errors"):
        m.assert_healthy()


def test_capacity_zero_redirect_and_slow_budget():
    m = Monitor(capacity=0, slow_ms=0.00001)

    def handle(r):
        assert "trace" not in r.extensions
        if r.url.path == "/":
            return httpx.Response(302, headers={"Location": "/redirected"})
        return httpx.Response(503)

    with (
        m.client(transport=httpx.MockTransport(handle), follow_redirects=True) as client,
        m.run("A", sample=True),
    ):
        assert client.get("https://test.invalid").status_code == 503
    assert m.snapshot()["calls"] == []
    stats = m.metrics()
    assert stats["skipped"] == 2 and stats["services"][0]["statuses"] == {"302": 1, "503": 1}
    with pytest.raises(AssertionError, match="2 slow"):
        m.assert_healthy(max_errors=1, max_slow=1)


def test_concurrent_async_contexts_and_trace():
    async def check():
        m = Monitor()
        seen = []

        async def prior(event, info):
            seen.append(event)

        async def handle(req):
            await req.extensions["trace"]("connection.connect_tcp.started", {})
            await asyncio.sleep(0)
            await req.extensions["trace"]("connection.connect_tcp.complete", {})
            return reply(req)

        async with m.async_client(transport=httpx.MockTransport(handle)) as client:

            async def job(i):
                with m.run(str(i)), m.step("tool" + str(i)):
                    await client.get("https://test.invalid", extensions={"trace": prior})

            await asyncio.gather(*(job(i) for i in range(100)))
        spans = m.snapshot()["calls"]
        assert len(seen) == 200 and len(spans) == 100
        assert all(c["operation"] == "tool" + c["run"] for c in spans)
        assert m.metrics()["peak_in_flight"] == 100
        assert all(c["phases"][0]["phase"] == "connect" for c in spans)

    asyncio.run(check())


def test_prometheus_and_snapshot_copy():
    parser = pytest.importorskip("prometheus_client.parser")
    m = Monitor()
    with (
        m.client(transport=httpx.MockTransport(reply)) as c,
        m.step("hi", service='test"\\value'),
    ):
        c.get("https://example.invalid")
    snap = m.snapshot()
    snap["calls"][0]["phases"].clear()
    assert m.snapshot()["calls"][0]["phases"]
    samples = [
        s for f in parser.text_string_to_metric_families(m.prometheus()) for s in f.samples
    ]
    assert any(s.name == "hopweave_duration_seconds_count" and s.value == 1 for s in samples)
    assert any(
        s.name == "hopweave_duration_seconds_bucket" and s.labels["le"] == "+Inf" and s.value == 1
        for s in samples
    )
    assert any(s.labels.get("service") == 'test"\\value' for s in samples)
