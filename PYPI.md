# Hopweave

**Hopweave is a Python library that monitors outgoing HTTP and HTTPS requests made with HTTPX.**
It shows where each API call spent time, whether it reused a connection, and whether the response finished downloading.
Record a test or workflow to get an interactive HTML timeline and a JSON trace, with no monitoring server to set up.
Compare runs to catch problems like a stream that stops early after the server returns `200 OK`.

## Install

~~~sh
python -m pip install "hopweave==1.0.0"
~~~

Hopweave 1.0.0 targets Python 3.9 or newer and HTTPX 0.28.1. [View the source and runnable demos](https://github.com/arpitx165/HopeWeave).

![Hopweave timeline with eight API calls. Search policies returns 429 and succeeds on retry while Fetch order is still running.](https://raw.githubusercontent.com/arpitx165/HopeWeave/7b9997dcfd61fa3935bc76e1e41675fe1be31faa/docs/images/request-timeline.png)

*In this local HTTPS demo, the policy search succeeded on its second attempt before the order lookup finished. The overlapping bars show why adding up the call durations would overstate the wait.*

## How monitoring works

1. **Send a request.** Use `monitor.client()` or `monitor.async_client()` in place of a plain HTTPX client. Hopweave wraps the transport that sends the request. Other clients in the same application are unaffected.
2. **Measure the connection.** For sampled calls, Hopweave times the connection, TLS handshake, request transmission and wait for headers when those events are available. It recognizes reuse when HTTPX returns the same network stream again.
3. **Follow the response.** As your application reads the body, Hopweave counts bytes and chunks. It records when the first and last chunks arrive and whether the read finished, failed or stopped early. A read timeout after HTTP 200 is still a timeout.
4. **Inspect the results.** Every instrumented call updates in-memory metrics. When a `monitor.record()` block exits, Hopweave writes an HTML report and a JSON trace, even if the call raised an exception. You can also call `monitor.save()` explicitly.

By default, Hopweave omits URLs, header text and body content from the reports. See [privacy and measurement limits](https://github.com/arpitx165/HopeWeave/blob/7b9997dcfd61fa3935bc76e1e41675fe1be31faa/README.md#privacy-and-measurement-limits) for details.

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

The local HTTPS demo returns status 200 in both runs. The second response ends after 26 of 102 bytes. Hopweave highlights the incomplete response and the failure phase.

![Comparison of two HTTP 200 responses. The baseline delivered 102 bytes and the current run stopped after 26 bytes with a RemoteProtocolError.](https://raw.githubusercontent.com/arpitx165/HopeWeave/7b9997dcfd61fa3935bc76e1e41675fe1be31faa/docs/images/stream-comparison.png)

## Investigate connection reuse

Check whether calls shared a connection, created new transports, or received an explicit request to close. Unknown connection identities are excluded from the reuse percentage.

![Five HTTPS calls reuse one shared connection four times. Creating fresh clients and receiving server close requests both result in zero reuse.](https://raw.githubusercontent.com/arpitx165/HopeWeave/7b9997dcfd61fa3935bc76e1e41675fe1be31faa/docs/images/connection-reuse.png)

[Documentation](https://github.com/arpitx165/HopeWeave/blob/7b9997dcfd61fa3935bc76e1e41675fe1be31faa/README.md) · [Trace format](https://github.com/arpitx165/HopeWeave/blob/7b9997dcfd61fa3935bc76e1e41675fe1be31faa/TRACE.md) · [Report an issue](https://github.com/arpitx165/HopeWeave/issues)
