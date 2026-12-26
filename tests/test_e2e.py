"""Check the entire public client and offline report flow using real loopback HTTPS."""

from examples.e2e import run


def test_https_report(tmp_path):
    data = run(tmp_path / "e2e")
    metrics = data["metrics"]
    assert metrics["finished"] == 1009
    assert metrics["retained"] == 13
    assert metrics["skipped"] == 996
    assert metrics["latency"]["failed"]["count"] == 2
    assert {r["operation"] for r in metrics["latency"]["operations"]} == {
        "/ping",
        "/order",
        "/policy",
        "/close",
        "/truncated",
    }
