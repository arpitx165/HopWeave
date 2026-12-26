"""Compare HTTPS reuse with one client, one client per call and explicit close."""

from argparse import ArgumentParser
from hopweave import Monitor
from demo import loopback


def generate(stem):
    m = Monitor()
    with loopback() as (url, verify), m.record(stem), m.run("HTTPS connection reuse"):

        def client():
            return m.client(base_url=url, verify=verify, trust_env=False, timeout=3)

        def send(c, name, path="/ping"):
            with m.step("Fetch record", service=name):
                c.get(path).raise_for_status()

        with client() as c:
            for _ in range(5):
                send(c, "Shared client")
        for _ in range(5):
            with client() as c:
                send(c, "Fresh clients")
        with client() as c:
            for _ in range(5):
                send(c, "Server close", "/close")

    m.assert_healthy()
    for s in m.snapshot()["connections"]:
        print(
            s["service"],
            s["reuse_percent"],
            "% reuse,",
            s["observed_tls_handshakes"],
            "TLS handshakes",
        )
    print(str(stem) + ".html")


if __name__ == "__main__":
    p = ArgumentParser(description=__doc__)
    p.add_argument("stem", nargs="?", default="reports/connections")
    generate(p.parse_args().stem)
