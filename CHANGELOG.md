# Hopweave release notes

## 1.1.0

Hopweave can now summarize a load test in one offline report and keep a few example requests for debugging.

- Use `Monitor(capacity=0)` for endpoint statistics with zero retained traces. This setting now produces the aggregate view automatically.
- Use `Monitor(aggregate=True, capacity=100)` to retain up to 100 traces across endpoints. Set `path_sample_rates` to control which paths receive samples.
- Switch between **All**, **Slow** and **Failed** to see call counts, mean, P50, P95, P99, P99.9 and maximum (P100) by service, method and operation. Percentiles are histogram estimates. Mean and maximum use measured durations.
- Check connection reuse and pool timeouts across all traffic. TLS handshakes, setup time and close headers reflect retained traces only.
- Run `python examples/e2e.py` in a checkout with the demo dependencies to verify 1,009 local HTTPS requests, including a 429 retry, a server close and an interrupted HTTP 200 response.

### Compatibility and limits

The default `Monitor()` keeps the request timeline. Existing complete snapshots still work with run comparison. Comparisons with skipped or evicted calls are inconclusive. Cross-run comparisons of aggregate percentiles are not available in 1.1.0.

Python 3.9+ and HTTPX 0.28.1 remain supported. The 100,000-call benchmark uses in-memory responses. It measures a fixed number of calls and makes no claim about sustained network requests per second.
