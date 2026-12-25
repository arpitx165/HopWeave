"""Measure the client overhead for an in-memory, streamed 256-byte HTTPX response."""

import argparse
import platform
import statistics
from time import perf_counter_ns

import httpx

from hopweave import Monitor


def respond(request):
    return httpx.Response(200, stream=httpx.ByteStream(b"x" * 256))


def measure(n, repeats):
    print(platform.python_version(), platform.machine(), "HTTPX", httpx.__version__)
    timings = {"plain HTTPX": [], "metrics": [], "detailed": []}
    clients = [
        httpx.Client(transport=httpx.MockTransport(respond)),
        Monitor(capacity=0).client(transport=httpx.MockTransport(respond)),
        Monitor().client(transport=httpx.MockTransport(respond)),
    ]
    try:
        for i in range(repeats + 1):
            for j in range(len(clients)):
                index = (i + j) % len(clients)
                name, client = list(timings)[index], clients[index]
                start = perf_counter_ns()
                for _ in range(n if i else 150):
                    client.get("https://benchmark.invalid/mock")
                if i:
                    timings[name].append((perf_counter_ns() - start) / 1000 / n)
    finally:
        for c in clients:
            c.close()
    baseline = statistics.median(timings["plain HTTPX"])
    for name, samples in timings.items():
        median = statistics.median(samples)
        print(f"{name:14} {median:7.2f} us/call    {median - baseline:+7.2f} us vs plain")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--calls", type=int, default=3000)
    parser.add_argument("--repeats", type=int, default=7)
    opts = parser.parse_args()
    measure(opts.calls, opts.repeats)
