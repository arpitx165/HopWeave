"""Compare a complete 200 with the same HTTP status and a truncated stream."""

from pathlib import Path
import argparse

import httpx

from demo import loopback
from hopweave import Monitor


def capture(url, verify, stem, baseline=None):
    monitor = Monitor()
    with monitor.record(stem, baseline=baseline), monitor.run("Support assistant"):
        with monitor.client(base_url=url, trust_env=False, verify=verify, timeout=3) as client:
            with monitor.step("Plan response", service="Model"):
                client.post("/plan", json={"example": True}).raise_for_status()
            with monitor.step("Look up customer", service="CRM"):
                client.get("/customer").raise_for_status()
            with monitor.step("Stream reply", service="Model"):
                path = "/compose" if baseline is None else "/truncated"
                with client.stream("POST", path, json={"example": True}) as response:
                    response.raise_for_status()
                    for _ in response.iter_bytes():
                        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, nargs="?", default=Path("reports/comparison"))
    folder = parser.parse_args().directory
    with loopback() as (url, verify):
        capture(url, verify, folder / "baseline")
        try:
            capture(url, verify, folder / "current", folder / "baseline.json")
        except (httpx.RemoteProtocolError, httpx.ReadError):
            print("Expected interruption after HTTP 200")
        else:
            raise AssertionError("Expected a truncated response")
    print(folder / "current-diff.html")


if __name__ == "__main__":
    main()
