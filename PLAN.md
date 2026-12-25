# Hopweave project plan

## What we want to solve

A support assistant calls a model, queries three tools in parallel and streams a reply. A customer sees a partial answer. An HTTP 200 in the logs tells the engineer that the server sent headers. Did the response finish? Which call failed? Did a retry keep the customer waiting?

**Our goal is to let a developer answer those questions from one test run.** The same evidence should work in a browser, in CI and as structured input for a coding assistant.

The first users are Python developers debugging outbound API calls in AI applications, SDKs and backend services. The first place to earn their trust is a failing integration test. We can evaluate production use once we have measured the overhead under sustained load.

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

## How a request becomes evidence

1. A shared Monitor creates a pooled sync or async client. A run groups calls and a step supplies a stable operation, service and optional attempt number.
2. The transport records the start, forwards the request stream and chains any existing trace callback. For sampled calls, it records available connection, TLS, write and response-header events.
3. The stream wrapper counts bytes and chunks as the application reads them. The monitor finalizes a call once on completion, failure or early close.
4. Process-local metrics count every transport call. A bounded ring retains selected completed records. A snapshot reports skips, evictions and open streams.
5. The report derives findings from those records and renders one offline waterfall. The JSON includes measured values and suggested checks. Retry links require explicit grouping.

[TRACE.md](TRACE.md) defines timing boundaries, fields and interpretation. [README.md](README.md) contains the public API examples.

## Current alpha

- [x] Instrument synchronous and asynchronous HTTPX clients with configurable timeouts, transport options, service aliases and sampling.
- [x] Keep request and response content out of the recorder. Preserve streamed uploads, cancellations and existing trace hooks.
- [x] Capture response timing, HTTP status, errors, partial reads and caller-managed retries.
- [x] Export aggregate Prometheus metrics, a JSON snapshot and an offline inspector with per-call details.
- [x] Provide a test gate for errors, unfinished calls and slow calls, independent of sampling.
- [x] Include local HTTPS demos, automated tests and a reproducible in-memory benchmark.

### Two acceptance scenarios

| Reproduce from the repository root | What to inspect |
| --- | --- |
| `python examples/demo.py reports/support` | Open `reports/support.html`. Follow the 429 to its successful second attempt. Compare the retry gap with the overlapping order lookup. |
| `python examples/demo.py --timeout reports/stalled` | Open `reports/stalled.html`. Find HTTP 200 with a read timeout, a partial response and the time since the last observed chunk. |

The examples simulate remote services over verified loopback HTTPS. Machine-specific timings vary. Overlapping calls mean a retry's recovery interval is not necessarily added to the total run duration.

## Proposed milestones

### 1. Validate the debugging experience

- [ ] Have Python developers diagnose the two examples with their usual logs and with Hopweave. Alternate the order. Record time to the first correct explanation, incorrect conclusions and missing context.
- [ ] Add a small pytest integration that saves a report for a failed test under a unique worker-safe path. Keep it opt-in.
- [ ] Compare two snapshots by service and operation. Report new errors, missing calls and latency changes with sample counts and coverage warnings.

**Exit check.** A test author can identify the failed phase, inspect the affected call and explain a change between two runs without needing a hosted service. Incomplete traces never silently count as successful requests.

### 2. Validate scale and compatibility

- [ ] Compare plain HTTPX, metrics only, sampled capture and detailed capture on identical HTTP/1.1 and HTTP/2 workloads. Include small calls, large streams, cancellations and saturated pools.
- [ ] Measure throughput, p50/p95/p99 latency, CPU, peak memory, open connections and retained records. Publish the workload, hardware and raw results alongside any performance claims.
- [ ] Test proxies, certificate configuration, connection reuse, long-lived processes and several concurrent workers. Define supported dependency versions from the test matrix.

**Exit check.** After streams close, in-flight counts return to zero, retained traces and series respect configured limits, and the measured overhead of each mode is documented. Set performance budgets from the first reproducible load test.

### 3. Make failures reproducible

- [ ] Add explicit local fixtures for rate limits, delayed headers, truncated bodies and disconnects. Avoid automatic retries or replay of captured requests.
- [ ] Provide an example that gives an agent a filtered JSON finding with call IDs. Treat captured strings as untrusted data.
- [ ] Explore a live viewer and a Go transport only after validating demand. Reuse the trace format and shared conformance fixtures.

**Exit check.** Developers can reproduce a failure offline and verify the fix with a regression test. No real provider credentials are required.

## Before a public release

- [ ] Check package and repository name availability and confirm the final name, copyright and license.
- [ ] Review exports for sensitive metadata, document proxy behavior and add CI for the supported Python versions.
- [ ] Build and test the wheel and source archive in a clean environment. Verify the offline viewer is included.
- [ ] Write release notes that distinguish verified support from experimental features. Choose a publishing destination separately.

Use [GIT.md](GIT.md) for the development workflow. This plan proposes future work and makes no release or hosting commitments.
