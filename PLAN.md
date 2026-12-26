# Hopweave project plan

## What we want to solve

A support assistant calls a model, queries three tools in parallel and streams a reply. A customer sees a partial answer. An HTTP 200 in the logs tells the engineer that the server sent headers. Did the response finish? Which call failed? Did a retry keep the customer waiting?

**Our goal is to let a developer answer those questions from one test run.** The same evidence should work in a browser, in CI and as structured input for a coding assistant.

The first users are Python developers debugging outbound API calls in AI applications, SDKs and backend services. The first place to earn their trust is a failing integration test. We can evaluate production use once we have measured the overhead under sustained load.

## Unreleased changes

The published 1.0.0 package covers the timeline and comparison workflows. This checkout adds aggregate reporting and endpoint sampling. The package version stays at 1.0.0 until the next release is prepared.

| Change | How to verify it |
| --- | --- |
| Group completed calls by service, HTTP method and operation. Report count, mean, P50, P95, P99, P99.9 and maximum for all, slow and failed calls. | [Latency tests](tests/test_latency.py) check known ranks, overlap, overflow and zero retention. |
| Select traces by declared path, keep one shared capacity and show retained counts beside each endpoint. | [Sampling tests](tests/test_path_sampling.py) cover template matching, overrides, eviction, label privacy and JSON round trips. |
| Show connection totals alongside latency. Separate all-call reuse and pool timeouts from sampled TLS, setup and close signals. | [Local HTTPS check](examples/e2e.py) and [automated test](tests/test_e2e.py) verify pooling, reconnects, a 429 retry and a response interrupted after HTTP 200. |
| Separate service counters, latency histograms and sampling policy. Share the HTML and JSON writer across the three views. | Run the full suite. Health gates and Prometheus use counters without computing endpoint percentiles. |
| Ship the aggregate template and document the offline workflow. | Check the [four report screenshots](README.md#verify-the-client-end-to-end), [trace contract](TRACE.md#aggregate-latency) and [package contents](GIT.md#build-locally). |

**Acceptance check.** Run `python examples/e2e.py` from a checkout with the demo dependencies. Expect 1,009 completed local HTTPS requests, two intentional failures, 13 retained traces and zero unfinished calls. The one HTML file embeds the same snapshot as the JSON file. The four screenshots come from this scenario.

The [aggregate benchmark](benchmarks/aggregate.py) exercises 100,000 in-memory calls with either zero retention or a shared limit of 100 traces. Sustained network throughput at 100,000 requests per second remains unverified.

## Design decisions

| Decision | Why we chose it | Trade-off |
| --- | --- | --- |
| Start with Python and HTTPX | Applications can keep HTTPX requests, responses, connection pooling and streaming. | Only traffic through an instrumented transport is visible. |
| Observe the response until exhaustion, error or close | A stream can fail after a 200. | Body timing includes time the application spends between reads. |
| Keep the HTTP status and final outcome separate | A timeout, an early close and a successful read need different follow-up checks. | A transport trace cannot establish application correctness. |
| Count every call and retain a bounded sample | Teams can check error budgets without retaining a detailed history of every request. | An evicted call cannot be reconstructed. |
| Use a standalone HTML report and versioned JSON | A test can attach an artifact without deploying a dashboard. | A saved report is a snapshot of one monitor. |
| Keep capture local and omit payloads by default | Most timing investigations need no prompts, response bodies or credentials. | Labels and opt-in headers still require review before sharing. |

The product idea to validate is whether explaining an incomplete stream or a recovered retry lets developers find the next useful check faster than their current logs and traces.

## Architecture

All capture happens inside the Python application. The transport observes a request while HTTPX handles network I/O. The monitor counts every call and independently decides which completed records to retain.

```mermaid
flowchart TD
    Scope["Run and step labels"] --> Call
    Transport["Sync or async transport"] -->|Start| Call["Per-call recorder"]
    Core["httpcore trace events"] -->|Sampled phases| Call
    Body["Response stream wrapper"] -->|Chunks, errors and close| Call
    Call -->|Every call| Stats["Service counters and connection observations"]
    Call -->|Aggregate mode| Latency["All, slow and failed histograms by path"]
    Call -->|Selected calls| Samples["Bounded timeline or endpoint queues"]
    Stats --> Snapshot["Monitor snapshot and retained findings"]
    Latency --> Snapshot
    Samples --> Snapshot
    Stats --> Budget["Health assertions"]
    Stats -.->|Optional| Text["Prometheus text"]
    Snapshot -->|record or save| Files["Standalone HTML and JSON"]

    classDef retained fill:#eaf7f3,stroke:#14836c,color:#103f36
    classDef output fill:#efedff,stroke:#6552ba,color:#332768
    class Stats,Samples,Latency retained
    class Files,Budget,Text output
```

[Monitor](src/hopweave/monitor.py) creates clients, scopes labels and synchronizes updates. The [transport](src/hopweave/transport.py) observes calls and responses. [Metrics](src/hopweave/metrics.py) counts every call and updates [latency distributions](src/hopweave/latency.py) in aggregate mode. The [sampler](src/hopweave/sampling.py) decides which calls to trace and retains them under the same group keys as the latency rows.

A snapshot captures counters, histogram bins and trace references under one lock. Percentile calculation and rendering happen after releasing it. The [report writer](src/hopweave/report.py) embeds JSON in the [timeline](src/hopweave/viewer.html), [aggregate report](src/hopweave/summary.html) or [comparison](src/hopweave/comparison.html). The application owns any optional Prometheus scrape endpoint.

## Connection and response lifecycle

This example follows a sampled HTTPS call. HTTPX owns the pool and socket. Hopweave observes transport events and how the caller consumes the response.

```mermaid
sequenceDiagram
    participant App as Application
    participant H as Hopweave
    participant P as HTTPX pool
    participant S as API server
    App->>H: Send a request
    H->>P: Forward request and trace hook
    alt A new connection is needed
        P->>S: Connect and negotiate TLS
        P-->>H: Available setup timings
    else A pooled connection is available
        Note over P,S: Reuse without a new handshake
    end
    P->>S: Send request
    alt Failure before headers
        P-->>H: Timeout or transport error
        H-->>App: Record failure and propagate error
    else Response headers arrive
        S-->>P: HTTP status and headers
        P-->>H: Response with stream
        H-->>App: Wrapped response
        loop As the application reads
            S-->>P: Body data
            P-->>H: Chunk
            H-->>App: Count bytes and pass through
        end
        alt Body fully consumed
            Note over H,P: Finish call. Pool may reuse socket.
        else Read fails or times out
            P-->>H: Read error
            H-->>App: Keep status, mark partial and raise
        else Caller stops early
            App->>H: Close response
            H->>P: Close underlying stream
            Note over H: Mark partial
        end
    end
```

**What the trace proves.** In a local HTTP/1.1 check, a peer that closed before headers produced no status. A peer that sent a 200 and only 3 of 12 declared bytes produced a body error with the status preserved. Sending all 12 bytes before closing produced a successful call. In each case the monitor finished with zero calls in flight.

**What remains unknown.** A call record describes the HTTP exchange. The current implementation cannot identify the initiator of a TCP reset, measure idle socket lifetime or prove that two requests used the same socket. Missing connect or TLS events can also reflect sampling or a transport that emits no events.

### Connection intelligence

[ConnectionTracker](src/hopweave/connections.py) uses the network stream object returned with the response to recognize repeated use. A bounded, thread-safe table of weak references avoids keeping connections alive. Each entry checks object identity to prevent memory address reuse from linking unrelated requests. No raw address is exported.

[The HTTPS experiment](examples/connections.py) compares a shared client, repeated client construction and explicit server close requests. Identical reuse rates can lead to different follow-up checks. The offline inspector shows the underlying calls. Local tests also verify HTTP/2 multiplexing, where response order can differ from request order.

**Next step.** Investigate pool checkout and release events to measure queue time, idle eviction and time held by unconsumed streams. Validate any new signal against instrumented test servers before using it to diagnose leaks. Current stream IDs and close headers alone cannot establish the TCP close initiator.

## How a request becomes evidence

1. A shared Monitor creates a pooled sync or async client. A run groups calls and a step supplies a stable operation, service and optional attempt number.
2. The transport records the start, forwards the request stream and chains any existing trace callback. For sampled calls, it records available connection, TLS, write and response-header events.
3. The stream wrapper counts bytes and chunks as the application reads them. The monitor finalizes a call once on completion, failure or early close.
4. Process-local metrics count every transport call. The timeline retains recent records. Aggregate mode can keep bounded samples per endpoint or skip all traces. A snapshot reports skips, evictions and open streams.
5. The report derives findings from those records and renders a timeline or a latency summary with optional trace samples. The JSON includes measured values and suggested checks. Retry links require explicit grouping.

[TRACE.md](TRACE.md) defines timing boundaries, fields and interpretation. [README.md](README.md) contains the public API examples.

## Version 1.0.0

- [x] Instrument synchronous and asynchronous HTTPX clients with configurable timeouts, transport options, service aliases and sampling.
- [x] Keep request and response content out of the recorder. Preserve streamed uploads, cancellations and existing trace hooks.
- [x] Capture response timing, HTTP status, errors, partial reads and caller-managed retries.
- [x] Export aggregate Prometheus metrics, a JSON snapshot and an offline inspector with per-call details.
- [x] Track observed connection reuse, pool timeouts, HTTP/2 stream IDs and explicit close requests.
- [x] Provide a test gate for errors, unfinished calls and slow calls, independent of sampling.
- [x] Save traces automatically at the end of a record block and compare two complete snapshots. [Try the comparison demo](README.md#compare-a-passing-run-with-a-broken-one).
- [x] Include local HTTPS demos, automated tests and a reproducible in-memory benchmark.

### Two acceptance scenarios

| Reproduce from the repository root | What to inspect |
| --- | --- |
| `python examples/demo.py reports/support` | Open `reports/support.html`. Follow the 429 to its successful second attempt. Compare the retry gap with the overlapping order lookup. |
| `python examples/demo.py --timeout reports/stalled` | Open `reports/stalled.html`. Find HTTP 200 with a read timeout, a partial response and the time since the last observed chunk. |

The [comparison engine](src/hopweave/compare.py) also accepts two saved snapshots. It groups calls by service, operation and HTTP method, checks coverage, and creates a separate offline report. A monitor can produce the current snapshot and comparison together on exit from `record()`.

The examples simulate remote services over verified loopback HTTPS. Machine-specific timings vary. Overlapping calls mean a retry's recovery interval is not necessarily added to the total run duration.

## Where Hopweave adds value

**Did the response finish after HTTP 200?** Hopweave keeps observing the response as the application reads it. That makes a broken body visible alongside the HTTP status, bytes received, last observed chunk and overlapping requests. A developer can inspect the saved HTML, and a test or coding agent can read the same evidence in JSON.

Other tools already cover large parts of this workflow.

| Need | Existing option | What Hopweave adds or leaves to that tool |
| --- | --- | --- |
| Connection pooling and low-level timing events | [HTTPX](https://www.python-httpx.org/advanced/clients/) and [httpcore](https://www.encode.io/httpcore/extensions/) | Hopweave uses these facilities to build a per-call timeline. |
| Automatic HTTP attachments in pytest | [pytest-httpdbg](https://pypi.org/project/pytest-httpdbg/) | The plugin already integrates with Allure. Hopweave uses an instrumented client with a record block or an explicit save call. |
| Service-wide distributed tracing | [OpenTelemetry HTTPX instrumentation](https://opentelemetry-python-contrib.readthedocs.io/en/latest/instrumentation/httpx/httpx.html) | Hopweave focuses on calls observed in one Python process. The comparison below tests a specific response-handling difference. |
| Proxy-level connection events | [mitmproxy event hooks](https://docs.mitmproxy.org/stable/api/events.html) | mitmproxy exposes connection and disconnection hooks at the proxy. Hopweave sees the effects on the HTTP exchange. |

### Local comparison with OpenTelemetry

We ran two separate sync clients against the same loopback HTTP/1.1 server using HTTPX 0.28.1. One used the default OpenTelemetry HTTPX instrumentor 0.67b2 with SDK 1.46.2 and an in-memory span exporter. The other used Hopweave 0.1.0a1. Each client called `get()` and attempted to read the entire body. The server declared 12 bytes on every 200 response.

| Server behavior | Default OpenTelemetry HTTP client span | Hopweave call record |
| --- | --- | --- |
| Closed before headers | Error with exception event, no HTTP status | `RemoteProtocolError`, no status |
| Closed after 3 bytes | 200, unset span status, no exception event | 200, `RemoteProtocolError`, partial, 3 bytes |
| Paused after 3 bytes past the 150 ms read timeout | 200, unset span status, no exception event | 200, `ReadTimeout`, partial, 3 bytes |
| Sent all 12 bytes | 200, unset span status, no exception event | 200, complete, 12 bytes |

**Both clients raised the same exceptions to the caller.** The difference was in the recorded evidence. [Unset is the default span status](https://opentelemetry.io/docs/specs/otel/trace/api/#set-status). In this setup the [HTTPX instrumentation](https://opentelemetry-python-contrib.readthedocs.io/en/latest/_modules/opentelemetry/instrumentation/httpx.html) ended its client span before the later body read failed. A surrounding application span or custom instrumentation can record that failure separately. This small check covers one configuration and protocol.

## Proposed milestones

### 1. Validate the debugging experience

- [ ] Have Python developers diagnose the two examples with their usual logs and with Hopweave. Alternate the order. Record time to the first correct explanation, incorrect conclusions and missing context.
- [ ] Add a small pytest integration that saves a report for a failed test under a unique worker-safe path. Keep it opt-in.
- [ ] Validate the comparison with real integration suites and repeated runs. Measure false alarms when traffic volumes or retry counts change.

**Exit check.** A test author can identify the failed phase, inspect the affected call and explain a change between two runs without needing a hosted service. Incomplete traces never silently count as successful requests.

### 2. Validate scale and compatibility

- [ ] Compare plain HTTPX, metrics only, sampled capture and detailed capture on identical HTTP/1.1 and HTTP/2 workloads. Include small calls, large streams, cancellations and saturated pools.
- [ ] Measure throughput, p50/p95/p99 latency, CPU, peak memory, open connections and retained records. Publish the workload, hardware and raw results alongside any performance claims.
- [ ] Test proxies, certificate configuration, connection reuse, long-lived processes and several concurrent workers. Define supported dependency versions from the test matrix.

**Exit check.** After streams close, in-flight counts return to zero, retained traces and series respect configured limits, and the measured overhead of each mode is documented. Set performance budgets from the first reproducible load test.

### 3. Make failures reproducible

- [x] Cover rate limits, delayed responses, truncated bodies and disconnects with local fixtures. The example caller controls retries.
- [ ] Provide an example that gives an agent a filtered JSON finding with call IDs. Treat captured strings as untrusted data.
- [ ] Explore a live viewer and a Go transport only after validating demand. Reuse the trace format and shared conformance fixtures.

**Exit check.** Developers can reproduce a failure offline and verify the fix with a regression test. No real provider credentials are required.

## Before the next release

- [ ] Run the supported Python version matrix in CI and verify proxy and certificate behavior.
- [ ] Review exported metadata, documentation and screenshots for sensitive labels or identifiers.
- [ ] Choose a new version and update package metadata and `__version__` together. Keep the 1.0.0 release intact.
- [ ] Build the release archives, install the wheel in a clean environment and check all three offline report templates. Confirm the image links in the PyPI description resolve at the published revision.
- [ ] Write release notes covering aggregate mode, endpoint sampling, compatibility and measured limits.

See [GIT.md](GIT.md) for the development workflow. Publishing the source, tagging a release and uploading a distribution are separate steps.
