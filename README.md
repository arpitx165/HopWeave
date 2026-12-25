# Hopweave

**See where an API call waited, where it failed, and whether the retry helped.**

Hopweave adds a local HTTP inspector to a Python HTTPX client. It groups model and tool calls into runs, follows response streams past the headers and writes a standalone waterfall for humans and structured JSON for test tools and coding agents. No telemetry server, account or model API key is required.

This is a local alpha for HTTPX 0.28.1. The working name and MIT license are provisional choices for this project. No public release has been made.

[Project plan](PLAN.md) · [Git and development guide](GIT.md) · [Trace format](TRACE.md)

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

No raw hosts, URLs, request headers, payloads, exception messages or response headers are stored by default. Static service names, operations, run labels and retry groups are visible in both exports. Never use secrets, personal data, raw URLs or prompts as labels. Opt-in response headers may contain sensitive or attacker-controlled text. Treat them as untrusted, including when passing JSON to an agent. Review files before sharing. Other client, SDK or application logs are outside Hopweave's control.

The optional response_headers allowlist permits retry-after, x-request-id, content-type, content-length, x-ratelimit-remaining, x-ratelimit-reset and server-timing. Values are clipped to 128 characters. For example, pass response_headers=("retry-after",). Authorization and cookie headers are rejected.

Transport timing comes from [HTTPX transports](https://www.python-httpx.org/advanced/transports/) and the [httpcore trace extension](https://www.encode.io/httpcore/extensions/). Connection setup can include DNS. Waiting for headers includes network and service time. Pool wait is not separately measured. Body time includes application delays between reads. The first chunk is a byte observation, not a model token. Headers, body size and timings cannot establish a model's internal reasoning time.

## Validate and benchmark

~~~sh
python -m pip install -e '.[test]'
python -m pytest -q
python benchmarks/local.py
~~~

The tests include real loopback HTTP/1.1 and HTTPS, TLS trust failure, connection reuse, partial reads, async cancellation, a saturated pool, a stalled response, concurrency, privacy checks and Prometheus parsing. To run without opening sockets, omit tests/test_loopback.py.

One local run on arm64, Python 3.12.11 and HTTPX 0.28.1 produced these median per-call times across seven batches of 3,000 requests to an in-memory 256-byte response, after warmup.

| Configuration | Time per call | Added time |
| --- | ---: | ---: |
| HTTPX | 32.03 µs | — |
| Metrics only | 37.66 µs | 5.63 µs |
| Full capture | 47.45 µs | 15.42 µs |

This isolates some client-side costs. MockTransport skips DNS, sockets, TLS and httpcore phase events. It cannot predict production throughput, memory pressure or tail latency. Benchmark against your own workload. HTTP/2 multiplexing, real proxies and sustained multi-process traffic still need evaluation.
