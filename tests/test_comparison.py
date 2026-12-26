import json
from copy import deepcopy
import asyncio

import httpx
import pytest

from hopweave import Monitor, compare
from hopweave.__main__ import main


def capture(names=("Get reply",), *, status=200, monitor=None):
    m = monitor or Monitor()

    def reply(req):
        return httpx.Response(
            status, headers={"Content-Length": "3"}, stream=httpx.ByteStream(b"abc")
        )

    with m.client(transport=httpx.MockTransport(reply)) as c:
        for name in names:
            with m.step(name, service="Docs"):
                c.get("https://private.invalid/?token=never-include-this")
    return m.snapshot()


def test_matching_and_median():
    old = capture(["a", "b", "a", "a"])
    new = capture(["b", "a", "a", "a"])
    for c, value in zip(old["calls"], (4, 1, 6, 500)):
        c["duration_ms"] = value
    for c, value in zip(new["calls"], (1, 20, 1000, 5)):
        c["duration_ms"] = value
    equal = compare(old, new, max_slowdown_ms=14)
    equal.assert_no_regressions()
    assert compare(old, new).verdict == "no_regression"
    slow = compare(old, new, max_slowdown_ms=13)
    assert slow.verdict == "regression"
    a, b = slow.data["operations"]
    assert a["operation"] == "a" and a["delta_ms"] == 14
    assert a["baseline"]["count"] == 3 and a["baseline"]["median_ms"] == 6
    assert b["operation"] == "b" and not b["regression"]


def test_added_missing_and_existing_errors():
    old = capture(["a", "b"])
    new = capture(["b", "c"])
    diff = compare(old, new)
    assert diff.data["regressions"] == 1
    assert diff.data["operations"][0]["flags"] == ["missing_operation"]
    assert any("new_operation" in r["flags"] for r in diff.data["operations"])
    compare(capture(status=503), capture(status=503)).assert_no_regressions()
    assert compare(capture(), capture(status=503)).verdict == "regression"


@pytest.mark.parametrize("case", ["empty", "skipped", "evicted", "open"])
def test_no_false_pass_or_missing_call(case):
    if case == "empty":
        new = Monitor().snapshot()
    elif case == "skipped":
        new = capture(monitor=Monitor(capacity=0))
    elif case == "evicted":
        new = capture(["x", "y"], monitor=Monitor(capacity=1))
    else:
        m = Monitor()
        with m.client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(200, stream=httpx.ByteStream(b"abc"))
            )
        ) as c:
            with c.stream("GET", "https://local.invalid"):
                new = m.snapshot()
    diff = compare(capture(), new)
    assert diff.verdict == "inconclusive"
    assert not any(r["regression"] for r in diff.data["operations"])
    assert all(r["flags"] == ["limited_coverage"] for r in diff.data["operations"])
    with pytest.raises(AssertionError, match="inconclusive"):
        diff.assert_no_regressions()


def test_record_propagates_timeout_and_produces_diff(tmp_path):
    class Truncated(httpx.SyncByteStream):
        def __iter__(self):
            yield b"abc"
            raise httpx.ReadTimeout("untrusted-server-message")

    monitor = Monitor()

    def bad(r):
        return httpx.Response(
            200,
            headers={"Content-Length": "12", "X-Request-Id": "private_id"},
            stream=Truncated(),
        )

    path = tmp_path / "new"
    with pytest.raises(httpx.ReadTimeout, match="untrusted-server-message"):
        with (
            monitor.record(path, baseline=capture(), check=True),
            monitor.step("Get reply", service="Docs"),
        ):
            with monitor.client(transport=httpx.MockTransport(bad)) as c:
                c.get("https://secret.invalid/")
    data = json.loads((tmp_path / "new-diff.json").read_text())
    for f in tmp_path.iterdir():
        assert "untrusted-server-message" not in f.read_text()
        assert "private_id" not in f.read_text()
        assert "secret.invalid" not in f.read_text()
    (row,) = data["operations"]
    assert row["flags"] == ["incomplete_2xx", "more_failures", "outcomes_changed"]
    assert row["current"]["example"]["status"] == row["baseline"]["example"]["status"] == 200
    assert row["current"]["example"]["declared_response_bytes"] == 12
    assert row["current"]["example"]["received_bytes"] == 3
    assert row["current"]["example"]["stage"] == "body"
    assert row["current"]["example"]["error"] == "ReadTimeout"


def test_async_early_close_check(tmp_path):
    async def run():
        m = Monitor()
        with (
            m.record(tmp_path / "early", baseline=capture(), check=True),
            m.step("Get reply", service="Docs"),
        ):
            async with m.async_client(
                transport=httpx.MockTransport(
                    lambda r: httpx.Response(200, stream=httpx.ByteStream(b"abc"))
                )
            ) as c:
                async with c.stream("GET", "https://test.invalid"):
                    pass

    with pytest.raises(AssertionError, match="Get reply"):
        asyncio.run(run())
    assert (tmp_path / "early-diff.html").is_file()


def test_bad_input_and_overwrite_protection(tmp_path):
    path = tmp_path / "test"
    with pytest.raises(ValueError):
        with Monitor().record(path, baseline=path.with_suffix(".json")):
            pass
    with pytest.raises(ValueError):
        compare({}, capture())
    with pytest.raises(ValueError):
        compare(capture(), capture(), max_slowdown_ms=-10)
    truncated = deepcopy(capture())
    truncated["calls"].clear()
    with pytest.raises(ValueError):
        compare(capture(), truncated)
    with pytest.raises(RuntimeError, match="original fault"):
        with Monitor().record(path, baseline=tmp_path / "missing.json"):
            raise RuntimeError("original fault")


def test_cli_and_escaped_labels(tmp_path):
    args = []
    bad = '</script><script>alert("x")</script>'
    for name, status in (("a", 200), ("b", 429), ("c", 200)):
        p = tmp_path / (name + ".json")
        p.write_text(
            json.dumps(capture([bad], status=status) if name != "c" else Monitor().snapshot())
        )
        args.append(str(p))
    suffix = ["-o", str(tmp_path / "diff"), "--check"]
    assert main(["compare", args[0], args[0], *suffix]) == 0
    assert main(["compare", args[0], args[2], *suffix]) == 2
    assert main(["compare", args[0], args[1], *suffix]) == 1
    html = (tmp_path / "diff.html").read_text()
    assert bad not in html and "__HOP_DATA__" not in html
    with pytest.raises(SystemExit):
        main(["compare", args[0], args[1], "-o", str(tmp_path / "a")])


@pytest.mark.parametrize(
    "method,status", [("HEAD", 200), ("GET", 304), ("GET", 204), ("CONNECT", 200)]
)
def test_no_body_length_for_non_body_responses(method, status):
    monitor = Monitor()
    with monitor.client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(status, headers={"Content-Length": "100"})
        )
    ) as c:
        c.request(method, "https://test.invalid")
    assert monitor.snapshot()["calls"][0]["declared_response_bytes"] is None
