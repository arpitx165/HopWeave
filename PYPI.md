# Hopweave

**Hopweave shows where Python HTTPX requests spend time and how they finish.**
Use the timeline to investigate a slow API, a connection failure or a response that stopped after HTTP 200.
For load tests, compare latency by endpoint and keep a few requests for debugging.
A recording writes a standalone HTML report and a JSON snapshot you can use in tests or share with a coding assistant.

## Install

~~~sh
python -m pip install --upgrade hopweave
~~~

Hopweave targets Python 3.9 or newer and HTTPX 0.28.1. [View the source and runnable demos](https://github.com/arpitx165/HopeWeave).

## Compare latency by path

Hopweave 1.1.0 adds an aggregate report with optional endpoint sampling. To run the [local HTTPS check](https://github.com/arpitx165/HopeWeave/blob/main/examples/e2e.py) from the repository, install the checkout with `python -m pip install -e '.[demo]'`, run `python examples/e2e.py` and open `reports/e2e.html`.

Use a fresh monitor for each load test. Group calls by method, service and a fixed path template such as `/orders/{id}`. Keep customer identifiers and query strings out of these labels.

~~~python
import httpx
from hopweave import Monitor

monitor = Monitor(capacity=0, slow_ms=350)
transport = httpx.MockTransport(lambda request: httpx.Response(200))
with monitor.record("reports/summary"), monitor.client(transport=transport) as client:
    for number in range(1000):
        with monitor.step("/orders/{id}", service="Orders"):
            client.get(f"https://example.invalid/orders/{number}")
~~~

Open `reports/summary.html` to compare the mean, P50, P95, P99, P99.9 and maximum (P100). The histogram estimates percentiles. With fewer than 1,000 calls in a group, P99.9 selects the maximum. A slow failure belongs to both subsets.

![Hopweave’s aggregate report shows latency by endpoint for 1,009 HTTPS calls, service-level connection reuse and 13 retained traces.](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/latency-all.png)

*The local HTTPS test made 1,000 pooled requests and nine diagnostic calls. This run had one slow call and two expected failures. The timings will vary on your machine.*

The screenshot comes from the HTTPS check. Reuse and pool timeouts cover all traffic. TLS handshakes, setup time and close headers come from retained traces. The in-memory snippet above uses no sockets and keeps zero traces.

[All calls](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/latency-all.png) · [Slow calls](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/latency-slow.png) · [Failed calls](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/latency-failed.png)

### Keep a few traces for debugging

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

![Two retained GET /policy calls in the end-to-end report. A 429 is followed by a successful 200.](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/latency-samples.png)

## Inspect individual calls

![Hopweave timeline with eight API calls. Search policies returns 429 and succeeds on retry while Fetch order is still running.](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/request-timeline.png)

*In this local HTTPS demo, the policy search succeeded on its second attempt before the order lookup finished. The overlapping bars show why adding up the call durations would overstate the wait.*

## How monitoring works

1. **Send a request.** Use `monitor.client()` or `monitor.async_client()` in place of a plain HTTPX client. Hopweave wraps the transport that sends the request. Other clients in the same application are unaffected.
2. **Measure the connection.** For sampled calls, Hopweave times the connection, TLS handshake, request transmission and wait for headers when those events are available. It recognizes reuse when HTTPX returns the same network stream again.
3. **Follow the response.** As your application reads the body, Hopweave counts bytes and chunks. It records when the first and last chunks arrive and whether the read finished, failed or stopped early. A read timeout after HTTP 200 is still a timeout.
4. **Inspect the results.** Every instrumented call updates in-memory metrics. When a `monitor.record()` block exits, Hopweave writes an HTML report and a JSON snapshot, even if the call raised an exception. You can also call `monitor.save()` explicitly.

By default, Hopweave omits URLs, header text and body content from the reports. See [privacy and measurement limits](https://github.com/arpitx165/HopeWeave/blob/main/README.md#privacy-and-measurement-limits) for details.

## Start with one client

This example makes a real request to the public GitHub API. Run it after installing Hopweave.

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

## Compare two runs

Use complete snapshots for comparisons. If either run skipped or evicted traces, the result is inconclusive. The local HTTPS demo returns status 200 in both runs. The second response ends after 26 of 102 bytes. Hopweave highlights the incomplete response and the failure phase.

![Comparison of two HTTP 200 responses. The baseline delivered 102 bytes and the current run stopped after 26 bytes with a RemoteProtocolError.](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/stream-comparison.png)

## Investigate connection reuse

Check whether calls shared a connection, created new transports, or received an explicit request to close. Unknown connection identities are excluded from the reuse percentage.

![Five HTTPS calls reuse one shared connection four times. Creating fresh clients and receiving server close requests both result in zero reuse.](https://raw.githubusercontent.com/arpitx165/HopeWeave/12bf1985f90e6718cf39bfdbc48bbc0dd96b2004/docs/images/connection-reuse.png)

[Documentation](https://github.com/arpitx165/HopeWeave/blob/main/README.md) · [Trace format](https://github.com/arpitx165/HopeWeave/blob/main/TRACE.md) · [Report an issue](https://github.com/arpitx165/HopeWeave/issues)
