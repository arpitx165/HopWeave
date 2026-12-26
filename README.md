# Hopweave

[![PyPI release](https://img.shields.io/pypi/v/hopweave?logo=pypi&logoColor=white)](https://pypi.org/project/hopweave/)
[![View PyPI download statistics](https://img.shields.io/badge/downloads-view%20stats-0a846d?logo=pypi&logoColor=white)](https://clickpy.clickhouse.com/dashboard/hopweave)
[![Python requirement](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fpypi.org%2Fpypi%2Fhopweave%2Fjson&query=%24.info.requires_python&label=python&color=3776AB&logo=python&logoColor=white)](https://pypi.org/project/hopweave/)
[![License](https://img.shields.io/pypi/l/hopweave?color=blue)](LICENSE)

**Hopweave shows where Python HTTPX requests spend time and how they finish.**
Use the timeline to investigate a slow API, a connection failure or a response that stopped after HTTP 200.
For load tests, compare latency by endpoint and keep a few requests for debugging.
A recording writes a standalone HTML report and a JSON snapshot you can use in tests or share with a coding assistant.

[End-to-end check](#verify-the-client-end-to-end) · [Load-test report](#load-testing-without-individual-traces) · [Trace samples](#keep-a-few-traces-for-debugging) · [Try the demo](#try-it-in-a-minute) · [How monitoring works](#how-monitoring-works) · [Compare runs](#compare-a-passing-run-with-a-broken-one) · [Connection reuse](#investigate-connection-reuse)

**New in 1.1.0** · Compare endpoint latency for all, slow and failed requests. Keep a bounded sample for debugging or turn off trace retention entirely. See the [release notes](CHANGELOG.md).

Install the library with `python -m pip install --upgrade hopweave`. The runnable examples below live in the source repository.

## Try it in a minute

From the repository root, use a Python 3.9+ virtual environment and run the [local HTTPS example](examples/e2e.py).

~~~sh
python -m pip install -e '.[demo]'
python examples/e2e.py
~~~

Open **`reports/e2e.html`** in your browser. The example starts a temporary server, sends real requests over verified loopback HTTPS and shuts down the server automatically. It requires no API credentials. A successful run prints `PASS` after checking the HTML against `reports/e2e.json`. Rerunning replaces both files.

![Hopweave’s aggregate report shows latency by endpoint for 1,009 HTTPS calls, service-level connection reuse and 13 retained traces.](docs/images/latency-all.png)

*The local HTTPS test made 1,000 pooled requests and nine diagnostic calls. This run had one slow call and two expected failures. The timings will vary on your machine.*

## Verify the client end to end

Use the tabs in the same report to check which paths contributed to the totals. The connection table always covers all traffic.

| Where to look | What to verify |
| --- | --- |
| [All](docs/images/latency-all.png) | Four worker threads make 1,000 pooled requests. Nine more requests check connection and response behavior. The two services have separate `/ping` rows. |
| [Slow](docs/images/latency-slow.png) | The server delays `/order` past the 150 ms threshold. Other calls may cross the threshold on a busy machine. |
| [Failed](docs/images/latency-failed.png) | The first `/policy` call returns 429. A separate `/truncated` response starts with HTTP 200 and ends before its declared length. |
| Connections · All traffic | The workers open four connections and reuse them 996 times. The diagnostic client reconnects after a server close and again after a truncated body. |
| [Trace samples](docs/images/latency-samples.png) | The test retains four initial pooled calls and nine diagnostic calls. Select **2** beside `/policy` to see the 429 and the successful retry. |

<details>
<summary>See the Slow and Failed views</summary>

![The Slow tab shows one delayed order request above the 150 ms threshold.](docs/images/latency-slow.png)

![The Failed tab groups the rate-limited policy lookup and interrupted HTTP 200 response by path.](docs/images/latency-failed.png)

</details>

**Connection coverage matters.** Reuse and pool timeouts cover all calls. TLS handshakes, setup times and HTTP close headers come from retained traces. This example deliberately retains the first request on each connection. The [in-memory benchmark](benchmarks/aggregate.py) has no sockets, so connection identities are unknown.

For an automated check, run `python -m pytest -q tests/test_e2e.py` with the [test dependencies](#validate-and-benchmark) installed. It writes to a temporary directory and leaves your saved report intact.

### Inspect a single request

These examples use the default timeline mode. Select a request to see how it overlaps with other calls and what happened after the headers arrived. In an aggregate report, the [Samples column](#keep-a-few-traces-for-debugging) opens individual retained requests.

~~~sh
python examples/demo.py reports/support
python examples/demo.py --timeout reports/stalled
~~~

* In `reports/support.html`, select **See next attempt** on the 429 response. The policy search succeeds before the order lookup finishes.
* In `reports/stalled.html`, the server sends HTTP 200 and two chunks, then stalls. The inspector shows the time from the last chunk to the read timeout.

![Eight calls on a timeline. Search policies returns 429 and succeeds on retry while Fetch order is still running.](docs/images/request-timeline.png)

To install the library alone, run `python -m pip install .` from this directory. Hopweave targets HTTPX 0.28.1.

## How monitoring works

1. **Send a request.** Use `monitor.client()` or `monitor.async_client()` in place of a plain HTTPX client. Hopweave wraps the transport that sends the request. Other clients in the same application are unaffected.
2. **Measure the connection.** For sampled calls, Hopweave times the connection, TLS handshake, request transmission and wait for headers when those events are available. It recognizes reuse when HTTPX returns the same network stream again.
3. **Follow the response.** As your application reads the body, Hopweave counts bytes and chunks. It records when the first and last chunks arrive and whether the read finished, failed or stopped early. A read timeout after HTTP 200 is still a timeout.
4. **Inspect the results.** Every instrumented call updates in-memory metrics. When a `monitor.record()` block exits, Hopweave writes an HTML report and a JSON snapshot, even if the call raised an exception. You can also call `monitor.save()` explicitly.

By default, Hopweave omits URLs, header text and body content from the reports. See [privacy and measurement limits](#privacy-and-measurement-limits) for details.

## Start with one client

This example makes a real request to the public GitHub API. Run it after installing Hopweave from this repository.

~~~python
from hopweave import Monitor

monitor = Monitor()
with monitor.record("reports/github"):
    with monitor.client(timeout=10) as client:
        with monitor.step("Fetch repository", service="GitHub"):
            response = client.get("https://api.github.com/repos/arpitx165/HopeWeave")
            response.raise_for_status()
~~~

Open `reports/github.html` to inspect the call, or read `reports/github.json` from a test. Each save replaces files with the same name. Use a distinct path per test or worker. Report generation is synchronous, so keep it outside the request path in a running service.

For async workloads, keep one pooled client per application event loop. Use a separate run scope per incoming job.

~~~python
import httpx
from hopweave import Monitor

monitor = Monitor(
    hosts={"model.example.com": "Model", "search.example.com": "Search"},
    capacity=512, max_services=24, sample_rate=0.02,
    slow_ms=1000, keep_errors=True, keep_slow=True,
)
limits = httpx.Limits(max_connections=100, max_keepalive_connections=20)

async def use_stream(url, consume):
    async with monitor.async_client(limits=limits, timeout=15) as client:
        with monitor.run("Answer question"):
            with monitor.step("Stream answer", service="Model"):
                async with client.stream("GET", url) as response:
                    response.raise_for_status()
                    async for chunk in response.aiter_bytes():
                        await consume(chunk)
~~~

Keep the client context outside a loop over jobs. A compatible SDK that accepts an httpx.Client or httpx.AsyncClient can receive one directly. The library does not automatically instrument other clients or SDKs. With an existing custom transport, pass it to monitor.client(transport=...) or explicitly wrap it with hopweave.Transport(monitor, inner) or hopweave.AsyncTransport(monitor, inner). A wrapper owns the supplied transport and forwards its close.

**Proxy configuration matters.** An explicit HTTPX transport bypasses environment proxy discovery. Pass proxy= explicitly when a proxy is required. Use verify= with an SSL context for custom certificate authorities. The factory accepts limits, verify, cert, proxy, http1, http2, retries, uds, local_address and socket_options for the underlying HTTP transport. Install the HTTPX http2 extra to opt into HTTP/2. When supplying an inner transport, configure these options on it directly. For custom mounts, wrap each transport and construct the HTTPX client yourself. A mount outside a wrapper is unobserved.

## Load testing without individual traces

Use `Monitor(capacity=0)` for an aggregate HTML report and JSON summary. Use a fresh monitor per test window.

~~~python
import httpx
from hopweave import Monitor

# Use an in-memory response for this example.
transport = httpx.MockTransport(lambda request: httpx.Response(200))
monitor = Monitor(capacity=0, slow_ms=350, max_operations=64)
with monitor.record("reports/summary"), monitor.client(transport=transport) as client:
    for number in range(1000):
        with monitor.step("/orders/{id}", service="Orders"):
            client.get(f"https://example.invalid/orders/{number}")

print(monitor.metrics()["latency"]["all"])
~~~

Open `reports/summary.html`. To instrument your own service, remove the mock transport and replace the example URL. Use a fixed path template in `step()` so IDs and query strings stay out of the report. Calls without a matching template or explicit step share the label `request`. One row represents a service, HTTP method and operation. The first 64 distinct combinations get their own rows by default. Extra combinations share one overflow row.

**All**, **Slow** and **Failed** each show count, arithmetic mean, P50, P95, P99, P99.9 and maximum (P100). Slow and failed populations can overlap. A bounded histogram estimates percentiles from completed calls, including unsampled traffic. The mean and maximum use measured durations. See [the field definitions](TRACE.md#aggregate-latency). No waterfall, individual call IDs or error records are retained in this mode.

Run `python benchmarks/aggregate.py` to generate `reports/aggregate-100k.html` with 100,000 in-memory HTTPX calls across four example paths. The benchmark simulates HTTP 503 responses and never contacts a public service. Its throughput depends on the machine and measures a single process.

P99.9 selects the maximum for groups with fewer than 1,000 calls. The benchmark measures 100,000 calls in total. It does not establish a requests-per-second limit for a network service.

### Keep a few traces for debugging

Run `python benchmarks/aggregate.py --sampled` from the repository root. Open `reports/aggregate-100k-sampled.html` and expand **Trace samples** below the path table. The benchmark keeps up to 100 samples while all 100,000 calls contribute to the summary.

~~~python
from hopweave import Monitor

monitor = Monitor(
    aggregate=True,
    capacity=100,
    sample_rate=0.001,
    path_sample_rates={"/health": 0, "/orders/{id}": 0.05, "/checkout": 1},
)
~~~

This configuration skips health-check traces, samples 5% of order lookups after the first and selects every checkout. The path matcher ignores query strings. It tries exact paths first, then templates where each parameter occupies one whole segment. For example, `/orders/42?expand=true` appears as `/orders/{id}`. An explicit `step()` label takes precedence. Unmatched calls use the label `request` and the default rate of 0.1%.

A positive rate selects the first eligible call for each service, method and path label starting with `/`, up to `max_operations`. The 100 slots in this example are shared. When they fill up, Hopweave evicts the oldest trace from the largest group. A quiet endpoint can keep its only example while a busy one cycles through its samples. Counts and percentiles always include every completed call in the group.

In the local HTTPS report, select **2** in the **Samples** column beside `GET /policy`. Expand a request to inspect its timings and JSON. **Show all matching paths** returns to the grouped list. The HTML contains all tabs, connection data and retained samples. It works even if you move it away from its companion JSON file.

![Two retained GET /policy calls in the end-to-end report. A 429 is followed by a successful 200.](docs/images/latency-samples.png)

## Architecture

Your application makes ordinary HTTPX calls. Hopweave observes them in the same Python process. You can generate a report on a laptop without running a database, dashboard server or metrics service.

```mermaid
flowchart TD
    App["Python app or test"] --> Client["HTTPX client with Hopweave"]
    Client <-->|HTTP or HTTPS| API["Third-party API"]
    Client --> Monitor["Monitor"]
    Monitor -->|Every call| Counters["Service and connection counters"]
    Monitor -->|Aggregate mode| Paths["All, slow and failed latency by path"]
    Monitor -->|Selected calls| Traces["Bounded trace samples"]
    Paths --> Report["Snapshot on record exit or save"]
    Counters --> Report
    Traces --> Report
    Report --> HTML["Offline timeline or aggregate report"]
    Report --> JSON["Same snapshot for tests and agents"]
    Counters -.->|monitor.prometheus| Route["Optional app metrics route"]

    Prom["Existing Prometheus server"] -.->|Scrapes| Route

    classDef local fill:#eaf7f3,stroke:#14836c,color:#103f36
    classDef optional fill:#f3f4f6,stroke:#697589,color:#354258,stroke-dasharray:5 4
    class Monitor,Counters,Paths,Traces,Report,HTML,JSON local
    class Route,Prom optional
```

The dotted path is optional. Your application can serve the text from `monitor.prometheus()` on a private endpoint for an existing Prometheus server to scrape.

[Project plan](PLAN.md) · [Git and development guide](GIT.md) · [Trace format](TRACE.md)

## What works today

| When | What you get |
| --- | --- |
| Make a sync or async request | HTTPX connection pooling, configurable TLS, timeouts and limits. Every instrumented call updates in-memory metrics. |
| Inspect a sampled call | Available connect, TLS, send and header wait timings, plus time to first and last body chunks, bytes read and the final outcome. |
| Group calls with `run()` and `step()` | A shared timeline for parallel work. Explicit retry labels link failed attempts to the next attempt and show the gap. |
| Review [connection reuse](#investigate-connection-reuse) | Per-service reuse, observed TLS handshakes, transport IDs and explicit close requests. |
| Call `metrics()` or `snapshot()` | Aggregate counts and latency buckets. A snapshot also includes retained calls and findings. |
| Use `Monitor(capacity=0)` | Per-path statistics for all, slow and failed calls with zero retained traces. |
| Use `Monitor(aggregate=True, capacity=100)` | The aggregate report and up to 100 trace samples. |
| Call `save()` | The selected offline HTML view and machine-readable JSON. |
| Call `assert_healthy()` | A test assertion over all calls, including traces skipped by sampling or evicted from memory. |

[Compare a passing run with a broken one](#compare-a-passing-run-with-a-broken-one) using the built-in comparison command. A plugin that automatically instruments an entire pytest session remains [planned](PLAN.md#proposed-milestones). See [connection lifecycle](#connection-lifecycle) for what a disconnect looks like.

## Compare a passing run with a broken one

Run comparison requires two complete snapshots. It reports an inconclusive result if either run skipped or evicted calls. Version 1.1.0 compares retained calls and median duration. Cross-run percentile comparisons are outside its scope.

**Both calls returned HTTP 200. The second was faster because it stopped after 26 of 102 bytes.** The included HTTPS demo reproduces this situation locally and generates a side-by-side report.

~~~sh
python examples/compare_runs.py
~~~

Open `reports/comparison/current-diff.html`. Select **Stream reply** to see the incomplete body, then select one of the other operations. The comparison also writes `current-diff.json` for a test runner or coding agent. No request is replayed by the comparison engine.

![Comparison of two HTTP 200 responses. The baseline delivered 102 bytes and the current run stopped after 26 bytes with a RemoteProtocolError.](docs/images/stream-comparison.png)

### Save automatically in a test

Use one monitor per test scenario. On a known-good run, wrap the test body in `with monitor.record("reports/baseline"):`. On subsequent runs, keep the same service and operation labels and write to a different stem.

~~~python
from hopweave import Monitor

def check_reply(url):
    monitor = Monitor()
    with monitor.record("reports/current", baseline="reports/baseline.json", check=True):
        with monitor.client(timeout=5) as client:
            with monitor.step("Stream reply", service="Model"):
                with client.stream("POST", url, json={"example": True}) as response:
                    response.raise_for_status()
                    for chunk in response.iter_bytes():
                        pass  # Consume the stream in your application.
~~~

The block writes the current JSON and HTML on exit, including on an exception. Supplying a baseline also writes a separate comparison pair. An application exception propagates after capture. If the application succeeds, `check=True` turns a regression or inconclusive comparison into an assertion failure. Keep reporting outside the request path and use unique output paths for parallel tests.

### Compare saved files in CI

~~~sh
python -m hopweave compare reports/comparison/baseline.json reports/comparison/current.json -o reports/review --max-slowdown-ms 100 --check
~~~

The example intentionally exits with code 1 because the current body was cut short. Without `--check`, successful report generation exits with code 0. With `--check`, 0 means no new regression, 1 means a regression, and 2 means inconclusive coverage or invalid input.

- Each group uses service, operation and HTTP method. All retained runs in each file are pooled. Repeated calls use counts and median durations. Use matching workloads and stable labels for meaningful results.
- More failures or partial reads, more incomplete 2xx responses, or a missing operation fail the comparison. An optional budget checks the increase in group median latency. An intentional early stop can count as an incomplete 2xx.
- A new operation and changed call counts are reported. More requests can increase the absolute failure count even when the rate stays constant.
- Empty, sampled-out, evicted or unfinished calls make the comparison inconclusive when either file lacks full coverage. A pre-existing failure in both runs can leave the regression check green. Use `assert_healthy()` separately to enforce absolute limits.

## Connection lifecycle

Reuse a client across calls so HTTPX can reuse connections. The client context closes the pool on exit. When streaming, use a response context so a break or exception also closes the response.

~~~python
import httpx
from hopweave import Monitor

monitor = Monitor()
limits = httpx.Limits(max_connections=20, max_keepalive_connections=5, keepalive_expiry=30)
timeout = httpx.Timeout(connect=3, read=10, write=5, pool=2)

with monitor.client(limits=limits, timeout=timeout) as client:
    for path in ("orders", "returns"):
        with monitor.step(path, service="Store"):
            client.get(f"https://api.example.com/{path}").raise_for_status()
~~~

These example settings allow up to 20 connections and 5 idle keep-alive connections, with a 30-second idle expiry. The pool timeout limits how long a call waits for an available connection. The read timeout limits the wait for more data during a read. Replace the example host before running the snippet.

**A completed response and a closed socket are different events.** A connection can stay open for another request after its response finishes. A detailed trace may show connect and TLS on the first request and neither on the next. Missing phases alone cannot prove reuse.

| Event | What appears in a retained call |
| --- | --- |
| No connection becomes available in time | `PoolTimeout` with no HTTP status |
| Connection setup or TLS fails | A connection error or timeout, with the failed phase when available |
| Peer disconnects before headers | No HTTP status. In the local HTTP/1.1 test, `RemoteProtocolError` occurred while waiting for headers. |
| Peer sends HTTP 200 and 3 of 12 declared bytes, then closes | Status `200`, outcome `error`, `partial=true`, 3 received bytes and `RemoteProtocolError` in the local test |
| Body stalls after headers | The original status and `ReadTimeout`. If bytes arrived, the report shows time since the last observed chunk. |
| Caller closes a successful stream before exhausting it | Outcome `partial`. This can be deliberate. |
| Complete body followed by a clean close | A successful 2xx response remains successful. |

The exact error can vary by protocol and transport. Hopweave records what the client observed. It assigns local stream IDs. It cannot count live sockets, report idle evictions or identify which machine initiated a TCP close or reset. `in_flight` counts unfinished calls. See the [request lifecycle diagram](PLAN.md#connection-and-response-lifecycle) and [local comparison with OpenTelemetry](PLAN.md#local-comparison-with-opentelemetry).

### Investigate connection reuse

Run `python examples/connections.py` and open `reports/connections.html`. The demo makes five sequential HTTPS calls in each scenario. Select a row in **Connection reuse**, then select a request and use **Show calls** to inspect the other requests on its connection.

![Five HTTPS calls reuse one shared connection four times. Creating fresh clients and receiving server close requests both result in zero reuse.](docs/images/connection-reuse.png)

| Scenario | Observed reuse | TLS handshakes | What to check |
| --- | --- | --- | --- |
| One client, server keeps the connection open | 4 of 5 | 1 | The first call establishes a connection. Later calls share it. |
| One client per call | 0 of 5 | 5 | Five transport IDs suggest moving client construction outside the loop. |
| One client, five responses requesting close | 0 of 5 | 5 | Check the server or proxy keep-alive policy. |

Hopweave tracks the identity of the [HTTPX network stream](https://www.python-httpx.org/advanced/extensions/#network_stream) when a response arrives. The first observation gets a monitor-local ID such as `C1`. Seeing the same object again counts as reuse. For HTTP/2, concurrent requests can share a connection while using separate HTTP/2 stream IDs.

**Reuse percentage** is reused calls divided by first-seen plus reused calls. It excludes unknown identities, including failures before headers. The first observation can happen on an already-open connection. The tracker spans runs in the same monitor. A trace that begins partway through a connection's lifetime can show 100% reuse.

The tracker keeps at most 1,024 weak references by default. Set `Monitor(max_tracked_connections=0)` to disable identity tracking. A missing, unsupported or over-limit identity yields unknown. Host addresses and socket handles stay out of reports. See [connection fields](TRACE.md#connection-observations) for the complete schema.

## Make errors explainable

* The monitor records an outcome separately from the HTTP status. A timeout during a 200 response remains a timeout. A 429 followed by a 200 still counts as one failed attempt.
* To link attempts, give each logical operation in a run a unique static retry_group label and consecutive attempt numbers. For example, use monitor.step("Search", service="Docs", retry_group="policy", attempt=attempt) around each HTTP call. Only one request per attempt is supported for linking. Missing or ambiguous pairs are left unlinked. The library never initiates application retries. Internal connection retries may yield additional transport phases.
* A retry finding measures the gap from the end of the failed call to the next start, then the elapsed time through the next completion. This includes local scheduling. It does not measure extra end-to-end run time.
* The inspector highlights the first retained error, or the longest call when all succeeded. Follow-up checks are deterministic suggestions. An HTTP trace cannot prove a particular server-side cause.
* The test report and agent export share a versioned snapshot. Read [the schema notes](TRACE.md) before automating decisions.

## Monitor and test

~~~python
# Use one fresh monitor per test to set a budget across all calls in that test.
monitor.save("artifacts/session")
monitor.assert_healthy(max_errors=0, max_slow=1)

# In a service, return this from a private scrape route.
text = monitor.prometheus()
# Content-Type: text/plain; version=0.0.4; charset=utf-8
~~~

The gate fails on unfinished calls, excessive slow calls or too many 4xx, 5xx, timeout, cancellation or transport errors. Closing a successful stream early is reported as partial and is allowed by this gate. If full consumption is mandatory, check the partial outcome too. Gates use every call recorded by the monitor, including skipped and evicted traces.

Metrics are process-local and use a short lock to update counters. The fixed histogram covers duration through consumption. Up to `max_services` aliases get their own series, with an additional overflow series named `__other__`. Exporting Prometheus text or a snapshot is explicit. No background threads, network export, disk writes or payload copies are added by the recorder during a call.

* The timeline defaults to `sample_rate=1.0` with one sampling decision per run. Aggregate mode defaults to `sample_rate=0.001` with one decision per call, even inside a run. An explicit `run(sample=True)` or `run(sample=False)` overrides this decision. Child asyncio tasks inherit the context, while new threads need their own scope or explicitly copied context.
* For a service, sample a small fraction of runs. Unsampled failures and slow calls can keep a timing summary without detailed network events. The timeline enables `keep_errors` and `keep_slow` by default. Aggregate mode disables both by default. `capacity=0` disables all retained call records, even forced sampling. Aggregate metrics remain available.
* The timeline keeps the latest completed records. Aggregate reports share a bounded trace budget across endpoints. Each traced call has at most 48 phases. In-flight calls consume additional memory until completion or closure. Bound concurrency and close streams. Use a shared monitor per process and create it after worker startup.

## Privacy and measurement limits

Raw hosts, URLs, header text, payloads and exception messages are omitted by default. Detailed traces can include numeric Content-Length values for requests and responses. Static service names, operations, run labels and retry groups are visible in both exports. Never use secrets, personal data, raw URLs or prompts as labels. Opt-in response headers may contain sensitive or attacker-controlled text. Treat them as untrusted, including when passing JSON to an agent. Review files before sharing. Other client, SDK or application logs are outside Hopweave's control.

The optional response_headers allowlist permits retry-after, x-request-id, content-type, content-length, x-ratelimit-remaining, x-ratelimit-reset and server-timing. Values are clipped to 128 characters. For example, pass response_headers=("retry-after",). Authorization and cookie headers are rejected.

Transport timing comes from [HTTPX transports](https://www.python-httpx.org/advanced/transports/) and the [httpcore trace extension](https://www.encode.io/httpcore/extensions/). Connection setup can include DNS. Waiting for headers includes network and service time. Pool wait is not separately measured. Body time includes application delays between reads. The first chunk is a byte observation, not a model token. Headers, body size and timings cannot establish a model's internal reasoning time.

## Validate and benchmark

~~~sh
python -m pip install -e '.[test]'
python -m pytest -q
python benchmarks/local.py
~~~

The tests include real loopback HTTP/1.1 and HTTPS, TLS trust failure, connection reuse, partial reads, async cancellation, a saturated pool, a stalled response, concurrency, privacy checks and Prometheus parsing. To run without opening sockets, use `python -m pytest -q --ignore=tests/test_loopback.py --ignore=tests/test_e2e.py`.

Use `python benchmarks/local.py` to compare plain HTTPX with instrumented clients. For 100,000 in-memory calls, run `python benchmarks/aggregate.py` with and without `--sampled`. These benchmarks omit DNS, sockets, TLS and httpcore phase events. Use the [end-to-end check](#verify-the-client-end-to-end) for real connection observations. See the [validation plan](PLAN.md#proposed-milestones) for work on sustained load and proxies.
