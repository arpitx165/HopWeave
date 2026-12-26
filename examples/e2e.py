"""Run a self-checking HTTPS scenario against the local demo server."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path

import httpx
from hopweave import Monitor

if __package__:
    from .demo import loopback
else:
    from demo import loopback


WORKERS = 4
PER_WORKER = 250


def exercise(monitor, url, verify):
    def client():
        return monitor.client(base_url=url, verify=verify, trust_env=False, timeout=5)

    def worker(_):
        # Sample each socket's first call. Count the remaining traffic without tracing it.
        with client() as c:
            for sample, repetitions in ((True, 1), (None, PER_WORKER - 1)):
                with (
                    monitor.run("Pooled requests", sample=sample),
                    monitor.step("/ping", service="Pooled workers"),
                ):
                    for _ in range(repetitions):
                        c.get("/ping").raise_for_status()

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        list(pool.map(worker, range(WORKERS)))

    with client() as c, monitor.run("Connection checks"):

        def get(path, attempt=1):
            operation = path.split("?")[0]
            # Trace the specific /ping probes that verify socket identity.
            probe = (
                monitor.run("Socket probe", sample=True)
                if operation == "/ping"
                else nullcontext()
            )
            with (
                probe,
                monitor.step(
                    operation,
                    service="Connection checks",
                    attempt=attempt,
                    retry_group="policy" if operation == "/policy" else "",
                ),
            ):
                return c.get(path)

        for path in ("/ping", "/ping", "/close", "/ping"):
            get(path).raise_for_status()
        if get("/policy").status_code != 429:
            raise AssertionError("Expected the local rate-limit response")
        get("/policy?retry", attempt=2).raise_for_status()
        get("/order").raise_for_status()
        try:
            get("/truncated")
        except (httpx.RemoteProtocolError, httpx.ReadError):
            pass
        else:
            raise AssertionError("The truncated response should have failed after HTTP 200")
        get("/ping").raise_for_status()


def verify_report(stem):
    data = json.loads(stem.with_suffix(".json").read_text(encoding="utf-8"))
    html = stem.with_suffix(".html").read_text(encoding="utf-8")
    embedded = html.split('id="trace">', 1)[1].split("</script>", 1)[0]
    assert json.loads(embedded) == data, "The HTML and JSON snapshots differ"
    m = data["metrics"]
    stats = m["latency"]
    assert m["started"] == m["finished"] == stats["all"]["count"] == WORKERS * PER_WORKER + 9
    assert m["in_flight"] == m["evicted"] == 0
    assert m["retained"] == len(data["calls"]) == WORKERS + 9
    assert stats["failed"]["count"] == 2
    samples = {
        (r["service"], r["operation"]): r["retained"] for r in m["trace_sampling"]["by_endpoint"]
    }
    assert samples == {
        ("Pooled workers", "/ping"): WORKERS,
        ("Connection checks", "/ping"): 4,
        ("Connection checks", "/policy"): 2,
        ("Connection checks", "/order"): 1,
        ("Connection checks", "/close"): 1,
        ("Connection checks", "/truncated"): 1,
    }
    assert stats["slow"]["count"] >= 1
    for row in stats["operations"]:
        d = row["all"]
        assert d["p50_ms"] <= d["p95_ms"] <= d["p99_ms"] <= d["p999_ms"] <= d["max_ms"]

    services = {s["service"]: s["connection_uses"] for s in m["services"]}
    assert services["Pooled workers"] == {
        "first_seen": WORKERS,
        "reused": WORKERS * (PER_WORKER - 1),
        "unknown": 0,
    }
    assert services["Connection checks"] == {"first_seen": 3, "reused": 6, "unknown": 0}
    assert sum(s["observed_tls_handshakes"] for s in data["connections"]) == WORKERS + 3

    checks = [c for c in data["calls"] if c["service"] == "Connection checks"]
    first, reused, close, reconnect, limited, retry, slow, broken, recovered = checks
    assert first["connection_id"] == reused["connection_id"] == close["connection_id"]
    assert close["close_requested_by"] == "response"
    assert reconnect["connection_id"] != close["connection_id"]
    assert limited["status"] == 429 and retry["status"] == 200
    assert any(f["kind"] == "retry" and f["recovered"] for f in data["findings"])
    assert slow["slow"] and slow["operation"] == "/order"
    assert broken["partial"] and broken["status"] == 200 and broken["error"]
    assert 0 < broken["received_bytes"] < broken["declared_response_bytes"]
    assert recovered["outcome"] == "ok" and recovered["connection_id"] != broken["connection_id"]
    return data


def run(stem=Path("reports/e2e")):
    monitor = Monitor(
        aggregate=True,
        capacity=16,
        sample_rate=0,
        slow_ms=150,
        path_sample_rates={"/ping": 0, "/policy": 1, "/order": 1, "/close": 1, "/truncated": 1},
    )
    with loopback() as (url, verify), monitor.record(stem):
        exercise(monitor, url, verify)
    monitor.assert_healthy(max_errors=2)
    return verify_report(stem)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O to enable the end-to-end assertions.")
    report = run()
    metrics = report["metrics"]
    print(
        f"PASS. {metrics['finished']} local HTTPS calls, {metrics['retained']} retained traces."
    )
    print("Verified connection reuse, close and reconnect, TLS, latency and report export.")
    print("Two expected failures: a 429 before retry and a truncated HTTP 200 response.")
    print("Open reports/e2e.html")
