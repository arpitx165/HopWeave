# Hopweave

**See where an API call waited, where it failed, and whether the retry helped.**

Hopweave adds a local HTTP inspector to a Python HTTPX client. It groups model and tool calls into runs, follows response streams past the headers and writes a standalone waterfall for humans and structured JSON for test tools and coding agents. No telemetry server, account or model API key is required.

This is a local alpha for HTTPX 0.28.1. The working name and MIT license are provisional choices for this project. No public release has been made.

[Project plan](PLAN.md) · [Git and development guide](GIT.md) · [Trace format](TRACE.md)

## Architecture

Your application makes ordinary HTTPX calls. Hopweave observes them in the same Python process. You can generate a report on a laptop without running a database, dashboard server or metrics service.

```mermaid
flowchart TD
    App["Python app or test"] --> Client["HTTPX client with Hopweave"]
    Client <-->|HTTP or HTTPS| API["Third-party API"]
    Client -->|Timings and outcomes| Monitor["In-process monitor"]
    Monitor -->|monitor.save| Report["Local snapshot"]
    Report --> HTML["Interactive HTML waterfall"]
    Report --> JSON["JSON for tests and agents"]
    Monitor -.->|monitor.prometheus| Route["Optional app metrics route"]
    Prom["Existing Prometheus server"] -.->|Scrapes| Route

    classDef local fill:#eaf7f3,stroke:#14836c,color:#103f36
    classDef optional fill:#f3f4f6,stroke:#697589,color:#354258,stroke-dasharray:5 4
    class Monitor,Report,HTML,JSON local
    class Route,Prom optional
```

**Capture is automatic for calls through the instrumented client.** Use `with monitor.record("reports/run"):` for automatic output on block exit or call `monitor.save("reports/run")` explicitly. Hopweave writes both files, including all the HTML and JavaScript. The dotted path is optional. Your application can expose the text from `monitor.prometheus()` on a private endpoint for an existing Prometheus server to scrape.

## What works today

| When | What you get |
| --- | --- |
| Make a sync or async request | HTTPX connection pooling, configurable TLS, timeouts and limits. Every instrumented call updates in-memory metrics. |
| Inspect a sampled call | Available connect, TLS, send and header wait timings, plus time to first and last body chunks, bytes read and the final outcome. |
| Group calls with `run()` and `step()` | A shared timeline for parallel work. Explicit retry labels link failed attempts to the next attempt and show the gap. |
| Review [connection reuse](#investigate-connection-reuse) | Per-service reuse, observed TLS handshakes, transport IDs and explicit close requests. |
| Call `metrics()` or `snapshot()` | Aggregate counts and latency buckets. A snapshot also includes retained calls and findings. |
| Call `save()` | An offline inspector with filters, a waterfall, failure details and suggested checks, plus machine-readable JSON. |
| Call `assert_healthy()` | A test assertion over all calls, including traces skipped by sampling or evicted from memory. |

[Compare a passing run with a broken one](#compare-a-passing-run-with-a-broken-one) using the built-in comparison command. A plugin that automatically instruments an entire pytest session remains [planned](PLAN.md#proposed-milestones). See [connection lifecycle](#connection-lifecycle) for what a disconnect looks like.

## Try it in a minute

Use Python 3.9 or newer. From this directory, run the following commands in a virtual environment.

~~~sh
python -m pip install -e '.[demo]'
python examples/demo.py reports/support
python examples/demo.py --timeout reports/stalled
~~~

Open the two HTML files under reports in a browser. The examples use real HTTPS on loopback, an ephemeral trusted certificate and simulated responses. No external service is called. The extra cryptography dependency is for the test server.

* **Support** shows a 429, the gap before a second attempt and its outcome. Select **See next attempt**. The recovery overlaps a parallel order lookup. Adding up every request duration would exaggerate the delay to the user.
* **Stalled** shows a failure after HTTP 200. The model endpoint sends two pieces of a reply and stalls. The inspector shows the time since the last chunk when the read failed.

The installed library only needs HTTPX and its transport stack. Install the wheel directly or use python -m pip install . from this directory.

## Compare a passing run with a broken one

**Both calls returned HTTP 200. The second was faster because it stopped after 26 of 102 bytes.** The included HTTPS demo reproduces this situation locally and generates a side-by-side report.

~~~sh
python examples/compare_runs.py
~~~

Open `reports/comparison/current-diff.html`. Select **Stream reply** to see the incomplete body, then select one of the other operations. The comparison also writes `current-diff.json` for a test runner or coding agent. No request is replayed by the comparison engine.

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

## Start with one client

~~~python
from hopweave import Monitor

monitor = Monitor(slow_ms=500, capacity=512)
with monitor.client(timeout=5) as client:
    try:
        with monitor.run("Order assistant"):
            with monitor.step("Look up order", service="Orders"):
                response = client.get("https://api.example.com/orders/42")
                response.raise_for_status()
    finally:
        monitor.save("artifacts/orders")
~~~

Replace the example endpoint with your own. The standard HTTPX response, errors and streaming APIs remain available. The save call writes artifacts/orders.json and artifacts/orders.html even if the request failed. Use a distinct path per test or worker, since saving overwrites files with the same stem. Saving and formatting are synchronous. Run them off the request path.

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

Metrics are process-local and use a short lock to update counters. The fixed histogram covers duration through consumption. Up to max_services aliases get their own series, with an additional overflow series named __other__. Exporting Prometheus text or a snapshot is explicit. No background threads, network export, disk writes or payload copies are added by the recorder during a call.

* For tests, sample_rate=1.0 is the default. Inside a run there is one sampling decision. Child asyncio tasks inherit the context, while new threads need their own scope or explicitly copied context.
* For a service, sample a small fraction of runs. Unsampled failures and slow calls can keep a timing summary without detailed network events. capacity=0 disables all retained call records, even forced sampling. Aggregate metrics remain available.
* A ring holds the most recently completed records. Each traced call has at most 48 phases. In-flight calls consume additional memory until completion or closure. Bound concurrency and close streams. Use a shared monitor per process and create it after worker startup.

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

The tests include real loopback HTTP/1.1 and HTTPS, TLS trust failure, connection reuse, partial reads, async cancellation, a saturated pool, a stalled response, concurrency, privacy checks and Prometheus parsing. To run without opening sockets, omit tests/test_loopback.py.

One local run of the original 0.1.0a1 build on arm64, Python 3.12.11 and HTTPX 0.28.1 produced these median per-call times across seven batches of 3,000 requests to an in-memory 256-byte response, after warmup.

| Configuration | Time per call | Added time |
| --- | ---: | ---: |
| HTTPX | 32.03 µs | — |
| Metrics only | 37.66 µs | 5.63 µs |
| Full capture | 47.45 µs | 15.42 µs |

This isolates some client-side costs. MockTransport skips DNS, sockets, TLS and httpcore phase events. It cannot predict production throughput, memory pressure or tail latency. Benchmark against your own workload. A local two-stream HTTP/2 multiplexing test is included. Real proxies and sustained multi-process traffic still need evaluation.
