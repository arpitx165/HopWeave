"""Adapters for HTTPX 0.28. No background tasks and no body buffering."""

from __future__ import annotations

from copy import copy
from time import perf_counter_ns

import httpx

from .monitor import METHODS, Monitor
from .connections import requests_close

_PHASE = {
    "connect_tcp": "connect",
    "connect_unix_socket": "connect",
    "start_tls": "tls",
    "send_connection_init": "write",
    "send_request_headers": "write",
    "send_request_body": "write",
    "receive_response_headers": "wait",
}
_MAX_PHASES = 48


def _outcome(error, status, partial):
    if error is not None:
        if isinstance(error, (httpx.TimeoutException, TimeoutError)):
            return "timeout"
        return "cancelled" if type(error).__name__ in ("Cancelled", "CancelledError") else "error"
    if status is None:
        return "error"
    if status >= 500:
        return "server_error"
    if status >= 400:
        return "client_error"
    if partial:
        return "partial"
    return "redirect" if 300 <= status < 400 else "ok"


class _Call:
    def __init__(self, monitor, request, transport_id):
        self.transport_id = transport_id
        self.connection_id = self.connection_ordinal = self.connection_age_ms = None
        self.connection_use = "unknown"
        self.close_requested_by = self.http2_stream_id = None
        self.request_close = requests_close(request.headers)
        self.mon = monitor
        self.scope = monitor._scope.get()
        self.service = self.scope.service or monitor._hosts.get(
            request.url.host.lower(), "unlabelled"
        )
        self.method = request.method if request.method in METHODS else "OTHER"
        self.scheme = request.url.scheme if request.url.scheme in ("http", "https") else "other"
        self.sampled = (
            monitor._sample()
            if self.scope.sampled is None
            else bool(monitor._capacity and self.scope.sampled)
        )
        self.status = self.version = self.headers_at = self.first_chunk = self.last_chunk = None
        self.request_size = self.response_size = None
        self.headers = None
        self.received = self.chunks = 0
        self.finished = self.truncated = False
        self.intervals = [] if self.sampled else None
        self.pending = {} if self.sampled else None
        if self.sampled:
            length = request.headers.get("content-length", "")
            if len(length) <= 18 and length.isascii() and length.isdecimal():
                self.request_size = int(length)
        self.id = monitor._begin()
        self.start = perf_counter_ns()

    def ms(self):
        return (perf_counter_ns() - self.start) / 1e6

    def phase(self, name, info):
        # Never retain info: it can contain raw requests, headers and exceptions.
        parts = name.rsplit(".", 2)
        if len(parts) != 3 or parts[1] not in _PHASE or self.finished:
            return
        key, event = parts[1:]
        if event == "started":
            self.pending[key] = self.ms()
        elif event in ("complete", "failed") and key in self.pending:
            self.interval(_PHASE[key], self.pending.pop(key), self.ms(), event == "failed")

    def interval(self, phase, start, end, failed=False):
        if len(self.intervals) < _MAX_PHASES:
            self.intervals.append(
                dict(
                    phase=phase,
                    offset_ms=round(start, 4),
                    duration_ms=round(max(0, end - start), 4),
                    failed=failed,
                )
            )
        else:
            self.truncated = True

    def response(self, response, wrapper):
        self.headers_at = self.ms()
        stream = response.extensions.get("network_stream")
        observed = self.mon._connections.observe(stream)
        if observed is not None:
            self.connection_id, self.connection_ordinal, self.connection_age_ms = observed
            self.connection_use = "first_seen" if self.connection_ordinal == 1 else "reused"
        status = response.status_code
        self.status = status if type(status) is int and 100 <= status <= 599 else None
        if self.sampled:
            # Count encoded body bytes, before HTTPX applies content decoding.
            # HEAD and 304 can advertise the size of an absent representation.
            if (
                self.status is not None
                and self.status >= 200
                and self.status not in (204, 205, 304)
                and self.method != "HEAD"
                and not (self.method == "CONNECT" and self.status < 300)
                and "transfer-encoding" not in response.headers
            ):
                length = response.headers.get("content-length", "").strip()
                if len(length) <= 18 and length.isascii() and length.isdecimal():
                    self.response_size = int(length)
            version = response.extensions.get("http_version", b"")
            if version in (b"HTTP/1.0", b"HTTP/1.1", b"HTTP/2", b"HTTP/3"):
                self.version = version.decode("ascii")
            if self.version == "HTTP/2":
                h2_id = response.extensions.get("stream_id")
                if type(h2_id) is int and 0 < h2_id < 2**31:
                    self.http2_stream_id = h2_id
            if self.version in ("HTTP/1.0", "HTTP/1.1"):
                from_response = requests_close(response.headers)
                if self.request_close or from_response:
                    self.close_requested_by = (
                        "both"
                        if self.request_close and from_response
                        else ("request" if self.request_close else "response")
                    )
            if self.mon._headers:
                self.headers = {
                    h: response.headers[h][:128]
                    for h in self.mon._headers
                    if h in response.headers
                }
        if response.is_stream_consumed or response.is_closed:
            # Mock/custom transports may supply an already buffered response.
            self.received = response.num_bytes_downloaded
            self.finish(partial=not response.is_stream_consumed)
        else:
            response.stream = wrapper(response.stream, self)
        return response

    def chunk(self, data):
        if data:
            self.last_chunk = self.ms()
            if self.first_chunk is None:
                self.first_chunk = self.last_chunk
            self.received += len(data)
            self.chunks += 1

    def finish(self, error=None, partial=False):
        if self.finished:
            return
        self.finished = True
        end = self.ms()
        outcome = _outcome(error, self.status, partial)
        m = self.mon
        slow = end >= m._slow_ms
        keep = m._capacity and (
            self.sampled
            or (slow and m._keep_slow)
            or (m._keep_errors and outcome not in ("ok", "redirect", "partial"))
        )
        span = None
        if keep:
            if self.sampled:
                for phase, start in self.pending.items():
                    self.interval(_PHASE[phase], start, end, error is not None)
                if self.headers_at is not None:
                    self.interval("body", self.headers_at, end, error is not None)
            scope = self.scope
            # Record standard exception classes only, never exception messages.
            error_type = None
            if error is not None:
                error_type = (
                    type(error).__name__
                    if type(error).__module__ == "httpx"
                    else ("Cancelled" if outcome == "cancelled" else "TransportError")
                )
            span = dict(
                id=self.id,
                run_id=scope.run,
                run=scope.name,
                operation=scope.operation,
                service=self.service,
                attempt=scope.attempt,
                retry_group=scope.retry_group or None,
                method=self.method,
                scheme=self.scheme,
                status=self.status,
                http_version=self.version,
                transport_id=self.transport_id,
                connection_id=self.connection_id,
                connection_use=self.connection_use,
                connection_ordinal=self.connection_ordinal,
                connection_age_ms=self.connection_age_ms,
                http2_stream_id=self.http2_stream_id,
                close_requested_by=self.close_requested_by,
                outcome=outcome,
                error=error_type,
                slow=slow,
                partial=partial,
                detailed=self.sampled,
                offset_ms=round((self.start - m._start) / 1e6, 4),
                duration_ms=round(end, 4),
                headers_ms=round(self.headers_at, 4) if self.headers_at is not None else None,
                first_chunk_ms=round(self.first_chunk, 4)
                if self.first_chunk is not None
                else None,
                last_chunk_ms=round(self.last_chunk, 4) if self.last_chunk is not None else None,
                chunks=self.chunks,
                received_bytes=self.received,
                declared_request_bytes=self.request_size,
                declared_response_bytes=self.response_size,
                response_headers=self.headers or {},
                phases=self.intervals or [],
                phases_truncated=self.truncated,
            )
        m._end(
            self.service,
            end,
            outcome,
            self.status,
            self.received,
            span,
            self.connection_use,
            isinstance(error, httpx.PoolTimeout),
        )


def _traced(request, call, is_async):
    if not call.sampled:
        return request
    previous = request.extensions.get("trace")

    def trace(name, info):
        call.phase(name, info)
        if previous is not None:
            return previous(name, info)

    async def atrace(name, info):
        call.phase(name, info)
        if previous is not None:
            await previous(name, info)

    # Preserve the original request, user trace hooks, and single-pass request stream.
    outgoing = copy(request)
    # Request.__getstate__ deliberately omits the stream and extensions.
    outgoing.stream = request.stream
    outgoing.extensions = {**request.extensions, "trace": atrace if is_async else trace}
    return outgoing


class _SyncBody(httpx.SyncByteStream):
    def __init__(self, stream, call):
        self.stream, self.call = stream, call

    def __iter__(self):
        try:
            for data in self.stream:
                self.call.chunk(data)
                yield data
        except GeneratorExit:
            raise  # A caller may still call close(), which marks a partial read.
        except BaseException as exc:
            self.call.finish(exc, partial=True)
            raise
        else:
            self.call.finish()

    def close(self):
        try:
            self.stream.close()
        except BaseException as exc:
            self.call.finish(exc, partial=True)
            raise
        self.call.finish(partial=True)


class _AsyncBody(httpx.AsyncByteStream):
    def __init__(self, stream, call):
        self.stream, self.call = stream, call

    async def __aiter__(self):
        try:
            async for data in self.stream:
                self.call.chunk(data)
                yield data
        except GeneratorExit:
            raise
        except BaseException as exc:
            self.call.finish(exc, partial=True)
            raise
        else:
            self.call.finish()

    async def aclose(self):
        try:
            await self.stream.aclose()
        except BaseException as exc:
            self.call.finish(exc, partial=True)
            raise
        self.call.finish(partial=True)


class Transport(httpx.BaseTransport):
    """Decorate one synchronous HTTPX transport. The wrapper owns its lifetime."""

    def __init__(self, monitor: Monitor, inner: httpx.BaseTransport):
        self.monitor, self.inner = monitor, inner
        self._transport_id = monitor._connections.transport_id()

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        call = _Call(self.monitor, request, self._transport_id)
        try:
            response = self.inner.handle_request(_traced(request, call, False))
            return call.response(response, _SyncBody)
        except BaseException as exc:
            call.finish(exc)
            raise

    def close(self):
        self.inner.close()

    def __enter__(self):
        self.inner.__enter__()
        return self

    def __exit__(self, *args):
        return self.inner.__exit__(*args)


class AsyncTransport(httpx.AsyncBaseTransport):
    """Decorate one asynchronous HTTPX transport. The wrapper owns its lifetime."""

    def __init__(self, monitor: Monitor, inner: httpx.AsyncBaseTransport):
        self.monitor, self.inner = monitor, inner
        self._transport_id = monitor._connections.transport_id()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        call = _Call(self.monitor, request, self._transport_id)
        try:
            response = await self.inner.handle_async_request(_traced(request, call, True))
            return call.response(response, _AsyncBody)
        except BaseException as exc:
            call.finish(exc)
            raise

    async def aclose(self):
        await self.inner.aclose()

    async def __aenter__(self):
        await self.inner.__aenter__()
        return self

    async def __aexit__(self, *args):
        return await self.inner.__aexit__(*args)
