"""Simulate a support assistant using real, verified HTTPS to loopback only."""

import argparse
import asyncio
import ipaddress
import json
import socket
import ssl
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx

from hopweave import Monitor


def tls_contexts(directory):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Loopback demo")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .issuer_name(name)
        .subject_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    cert_file, key_file = directory / "cert.pem", directory / "key.pem"
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(str(cert_file), str(key_file))
    return server, ssl.create_default_context(cafile=str(cert_file))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_POST(self):
        self.rfile.read(int(self.headers.get("content-length", "0")))
        self.do_GET()

    def do_GET(self):
        path = self.path
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        pause = {
            "/plan": 0.092,
            "/customer": 0.065,
            "/order": 0.222,
            "/policy": 0.030,
            "/policy?retry": 0.102,
            "/shipment": 0.078,
            "/compose": 0.084,
            "/truncated": 0.084,
            "/draft": 0.041,
        }
        time.sleep(pause.get(path, 0))
        status = 429 if path == "/policy" else 200
        streaming = path in ("/compose", "/stall", "/truncated")
        if streaming:
            parts = [
                b"data: " + text + b"\n\n"
                for text in (
                    b"Your",
                    b" order",
                    b" is",
                    b" in transit.",
                    b" We expect delivery",
                    b" tomorrow.",
                )
            ]
        else:
            parts = [json.dumps({"ok": status == 200, "example": "x" * 250}).encode()]
        self.send_response(status)
        self.send_header("Content-Type", "text/event-stream" if streaming else "application/json")
        self.send_header("Content-Length", str(sum(map(len, parts))))
        if path == "/close":
            self.send_header("Connection", "close")
            self.close_connection = True
        if status == 429:
            self.send_header("Retry-After", "0")
        try:
            self.end_headers()
            for i, part in enumerate(parts):
                if path == "/truncated" and i == 2:
                    self.close_connection = True
                    return
                if i:
                    time.sleep(0.65 if path == "/stall" and i == 2 else 0.044)
                self.wfile.write(part)
                self.wfile.flush()
        except (ConnectionError, ssl.SSLError):
            pass


@contextmanager
def loopback(tls=True):
    """Create one local test server and trust its temporary certificate in this client."""
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        verify = True
        if tls:
            with tempfile.TemporaryDirectory() as temp:
                server_context, verify = tls_contexts(Path(temp))
                server.socket = server_context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            scheme = "https" if tls else "http"
            yield f"{scheme}://127.0.0.1:{server.server_port}", verify
        finally:
            server.shutdown()
            thread.join()


async def assistant(monitor, url, verify):
    async with monitor.async_client(
        base_url=url,
        timeout=3,
        verify=verify,
        trust_env=False,
        limits=httpx.Limits(max_connections=8, max_keepalive_connections=4),
    ) as client:

        async def fetch(name, service, path, attempt=1):
            with monitor.step(
                name,
                service=service,
                attempt=attempt,
                retry_group="policy-lookup" if service == "Knowledge" else "",
            ):
                response = await client.get(path)
            if response.status_code == 429 and attempt == 1:
                # A deliberate, caller-managed retry. Hopweave never replays traffic.
                await asyncio.sleep(0.055)
                return await fetch(name, service, path + "?retry", 2)
            response.raise_for_status()

        with monitor.run("Support assistant"):
            with monitor.step("Plan response", service="Model"):
                (await client.post("/plan", json={"task": "return status"})).raise_for_status()
            await asyncio.gather(
                fetch("Look up customer", "CRM", "/customer"),
                fetch("Fetch order", "Orders", "/order"),
                fetch("Search policies", "Knowledge", "/policy"),
            )
            await fetch("Track shipment", "Shipping", "/shipment")
            with monitor.step("Stream reply", service="Model"):
                async with client.stream("POST", "/compose", json={"style": "brief"}) as response:
                    response.raise_for_status()
                    async for _ in response.aiter_bytes():
                        pass
            with monitor.step("Save draft", service="Helpdesk"):
                (await client.post("/draft", json={"example": True})).raise_for_status()


def interrupted(monitor, url, verify):
    """Return headers and two chunks, then intentionally exceed the read timeout."""
    with monitor.client(base_url=url, verify=verify, trust_env=False, timeout=3) as client:
        with monitor.run("Interrupted reply"):
            with monitor.step("Plan response", service="Model"):
                client.post("/plan", json={"example": True}).raise_for_status()
            with monitor.step("Look up customer", service="CRM"):
                client.get("/customer").raise_for_status()
            with monitor.step("Stream reply", service="Model"):
                try:
                    with client.stream(
                        "POST",
                        "/stall",
                        json={"example": True},
                        timeout=httpx.Timeout(3, read=0.18),
                    ) as r:
                        r.raise_for_status()
                        for _ in r.iter_bytes():
                            pass
                except httpx.ReadTimeout:
                    return
                raise AssertionError("Expected a stalled response")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stem", nargs="?", default="support-run")
    parser.add_argument(
        "--timeout", action="store_true", help="Simulate a 200 that stalls during the body"
    )
    args = parser.parse_args()
    monitor = Monitor(slow_ms=200, response_headers=("retry-after",))
    with loopback() as (url, verify):
        if args.timeout:
            interrupted(monitor, url, verify)
        else:
            asyncio.run(assistant(monitor, url, verify))
    print(*monitor.save(args.stem), sep="\n")
    monitor.assert_healthy(max_errors=1)  # an intentional HTTP 429 or read timeout


if __name__ == "__main__":
    main()
