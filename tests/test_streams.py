import asyncio

import httpx
import pytest

from hopweave import Monitor


class Parts(httpx.SyncByteStream):
    def __init__(self, fail):
        self.fail = fail
        self.closed = False

    def __iter__(self):
        yield b"first"
        if self.fail:
            raise httpx.ReadTimeout("sensitive")
        yield b"second"

    def close(self):
        self.closed = True


@pytest.mark.parametrize("case", ["partial", "ok", "timeout"])
def test_stream_states(case):
    m = Monitor()
    stream = Parts(case == "timeout")
    with m.client(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, stream=stream))
    ) as c:
        with c.stream("GET", "https://test.invalid/") as res:
            assert m.metrics()["in_flight"] == 1
            assert m.snapshot()["calls"] == []
            with pytest.raises(AssertionError, match="1 unfinished"):
                m.assert_healthy()
            it = res.iter_raw()
            assert next(it) == b"first"
            if case == "ok":
                assert list(it) == [b"second"]
            if case == "timeout":
                with pytest.raises(httpx.ReadTimeout):
                    next(it)
    assert stream.closed and m.metrics()["in_flight"] == 0
    (call,) = m.snapshot()["calls"]
    assert call["outcome"] == case
    assert call["partial"] == (case != "ok")
    assert call["received_bytes"] == (11 if case == "ok" else 5)
    assert call["duration_ms"] >= call["first_chunk_ms"] >= call["headers_ms"]
    if case == "timeout":
        assert call["status"] == 200 and call["error"] == "ReadTimeout"
        assert m.snapshot()["findings"][0]["title"] == "Read timed out during the body"
        with pytest.raises(AssertionError):
            m.assert_healthy()


def test_async_partial_read_and_cancel_during_stream():
    async def run():
        m = Monitor()
        ready = asyncio.Event()
        closed = []

        class Stream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"aaa"
                ready.set()
                await asyncio.Event().wait()

            async def aclose(self):
                closed.append(1)

        async with m.async_client(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, stream=Stream()))
        ) as c:
            async with c.stream("GET", "https://test.invalid/") as res:
                async for chunk in res.aiter_bytes():
                    assert chunk == b"aaa"
                    break
            task = asyncio.create_task(c.get("https://test.invalid/"))
            await asyncio.wait_for(ready.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert len(closed) == 2
        assert m.metrics()["in_flight"] == 0
        first, second = m.snapshot()["calls"]
        assert first["outcome"] == "partial"
        assert second["outcome"] == "cancelled"
        assert first["received_bytes"] == second["received_bytes"] == 3

    asyncio.run(run())


def test_phase_budget():
    m = Monitor()

    def handler(req):
        for _ in range(100):
            req.extensions["trace"]("connection.connect_tcp.started", {})
            req.extensions["trace"]("connection.connect_tcp.failed", {})
        return httpx.Response(500)

    with m.client(transport=httpx.MockTransport(handler)) as c:
        c.get("https://test.invalid")
    (call,) = m.snapshot()["calls"]
    assert len(call["phases"]) == 48 and call["phases_truncated"]
    assert all(p["failed"] for p in call["phases"])
