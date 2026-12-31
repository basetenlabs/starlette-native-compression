from __future__ import annotations

import asyncio
import re
import threading
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from . import _native

Message = dict[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Message, Receive, Send], Awaitable[None]]
Headers = list[tuple[bytes, bytes]]

_CODECS = ("zstd", "br", "gzip")
_QVALUE = re.compile(rb"q\s*=\s*(0(?:\.[0-9]{0,3})?|1(?:\.0{0,3})?)", re.IGNORECASE)
_TRANSFORM_HEADERS = {b"content-length", b"transfer-encoding", b"etag", b"accept-ranges"}
_SKIP_HEADERS = {
    b"content-encoding",
    b"content-range",
    b"content-md5",
    b"digest",
    b"content-digest",
    b"repr-digest",
    b"signature",
    b"signature-input",
}


def _header_values(headers: Headers, name: bytes) -> list[bytes]:
    return [value for key, value in headers if key.lower() == name]


def _tokens(headers: Headers, name: bytes) -> list[bytes]:
    return [
        part.strip().lower()
        for value in _header_values(headers, name)
        for part in value.split(b",")
    ]


def _negotiate(headers: Headers, encodings: tuple[str, ...]) -> tuple[str | None, bool]:
    qualities: dict[bytes, float] = {}
    for item in _tokens(headers, b"accept-encoding"):
        coding, separator, parameters = item.partition(b";")
        match = _QVALUE.fullmatch(parameters.strip())
        quality = float(match[1]) if match else float(not separator)
        coding = coding.strip()
        qualities[coding] = max(quality, qualities.get(coding, 0.0))

    wildcard = qualities.get(b"*", 0.0)
    identity = qualities.get(b"identity", 1.0 if qualities.get(b"*") != 0 else 0.0)
    selected = None
    # Implicit identity is a fallback. Explicit identity can outrank a codec.
    best = qualities.get(b"identity", 0.0)
    for encoding in encodings:
        quality = qualities.get(encoding.encode("ascii"), wildcard)
        if quality > best or (quality > 0 and quality == best and selected is None):
            selected, best = encoding, quality
    return selected, identity > 0


def _vary(headers: Headers) -> Headers:
    vary = _tokens(headers, b"vary")
    if b"accept-encoding" in vary or b"*" in vary:
        return headers
    return [*headers, (b"vary", b"Accept-Encoding")]


def _content_length(headers: Headers) -> int | None:
    values = _header_values(headers, b"content-length")
    if len(values) == 1 and values[0].isdigit():
        try:
            return int(values[0])
        except ValueError:
            pass
    return None


def _without_transform_headers(headers: Headers) -> Headers:
    return [
        (name, value)
        for name, value in headers
        if name.lower() not in _TRANSFORM_HEADERS
    ]


async def _plain_error(
    send: Send,
    status: int,
    body: bytes,
    headers: Headers | None = None,
    *,
    head_request: bool = False,
) -> None:
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"text/plain; charset=utf-8"),
                (b"content-length", str(len(body)).encode("ascii")),
                *(headers or []),
            ],
        }
    )
    await send({"type": "http.response.body", "body": b"" if head_request else body})


class _WireLimitExceeded(Exception):
    pass


async def _read_encoded_body(receive: Receive, limit: int) -> bytes | None:
    chunks = bytearray()
    while True:
        message = await receive()
        if message["type"] == "http.disconnect":
            return None
        chunk = message.get("body", b"")
        if len(chunk) > limit - len(chunks):
            raise _WireLimitExceeded
        if not message.get("more_body", False) and not chunks:
            return bytes(chunk)
        chunks.extend(chunk)
        if not message.get("more_body", False):
            return bytes(chunks)


def _validate_encodings(encodings: Sequence[str], name: str) -> tuple[str, ...]:
    codecs = tuple(encodings)
    if not codecs or any(codec not in _CODECS for codec in codecs):
        raise ValueError(f"{name} must contain gzip, zstd, or br")
    return codecs


class CompressionMiddleware:
    """Decode compressed HTTP requests and negotiate compression for HTTP responses."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        request_encodings: Sequence[str] = _CODECS,
        response_encodings: Sequence[str] = _CODECS,
        decompress_requests: bool = True,
        compress_responses: bool = True,
        max_compressed_size: int = 16 * 1024 * 1024,
        max_decoded_size: int = 64 * 1024 * 1024,
        min_response_size: int = 1024,
        max_in_flight: int = 16,
        zstd_level: int = 3,
    ) -> None:
        self.app = app
        self.request_encodings = _validate_encodings(
            request_encodings, "request_encodings"
        )
        self.response_encodings = _validate_encodings(
            response_encodings, "response_encodings"
        )
        if (
            max_compressed_size <= 0
            or max_decoded_size <= 0
            or type(max_in_flight) is not int
            or max_in_flight <= 0
            or min_response_size < 0
        ):
            raise ValueError(
                "max_compressed_size, max_decoded_size, and max_in_flight must be "
                "positive; min_response_size must be nonnegative"
            )
        min_level, max_level = _native.ZSTD_LEVEL_BOUNDS
        if type(zstd_level) is not int or not min_level <= zstd_level <= max_level:
            raise ValueError(
                f"zstd_level must be an integer from {min_level} to {max_level}"
            )
        self.decompress_requests = decompress_requests
        self.compress_responses = compress_responses
        self.zstd_level = zstd_level
        self.max_compressed_size = max_compressed_size
        self.max_decoded_size = max_decoded_size
        self.min_response_size = min_response_size
        self._request_slots = threading.BoundedSemaphore(max_in_flight)
        self._response_slots = threading.BoundedSemaphore(max_in_flight)

    async def __call__(self, scope: Message, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        if self.decompress_requests:
            codings = _tokens(scope.get("headers", []), b"content-encoding")
            if codings and codings != [b"identity"]:
                await self._decode_request(scope, receive, send, codings)
                return

        await self._call_app(scope, receive, send)

    async def _decode_request(
        self, scope: Message, receive: Receive, send: Send, codings: list[bytes]
    ) -> None:
        encoding = next(
            (
                codec
                for codec in self.request_encodings
                if codings == [codec.encode("ascii")]
            ),
            None,
        )
        if encoding is None:
            accepted = ", ".join(self.request_encodings).encode("ascii")
            await _plain_error(
                send,
                415,
                b"Unsupported request Content-Encoding",
                [(b"accept-encoding", accepted)],
            )
            return

        if not self._request_slots.acquire(blocking=False):
            await _plain_error(send, 503, b"Too many in-flight codec operations")
            return
        try:
            await self._decode_and_call_app(scope, receive, send, encoding)
        finally:
            self._request_slots.release()

    async def _decode_and_call_app(
        self, scope: Message, receive: Receive, send: Send, encoding: str
    ) -> None:
        try:
            encoded = await _read_encoded_body(receive, self.max_compressed_size)
            if encoded is None:
                return
            decoding = asyncio.ensure_future(
                _native.decompress(encoded, encoding, self.max_decoded_size)
            )
            del encoded
            # After collecting the full request, ASGI receive waits for a peer
            # disconnect. Stop queued decoding promptly if the client leaves;
            # the native worker itself owns any acquired codec permit.
            peer = asyncio.ensure_future(receive())
            pending_message = None
            try:
                await asyncio.wait((decoding, peer), return_when=asyncio.FIRST_COMPLETED)
                if peer.done():
                    pending_message = peer.result()
                    if pending_message["type"] == "http.disconnect":
                        return
                body = await decoding
            finally:
                for task in (decoding, peer):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(decoding, peer, return_exceptions=True)
        except _WireLimitExceeded:
            await _plain_error(send, 413, b"Compressed request body too large")
            return
        except _native.OutputLimitExceeded:
            await _plain_error(send, 413, b"Decoded request body too large")
            return
        except _native.DecodeError:
            await _plain_error(send, 400, b"Invalid compressed request body")
            return

        headers = [
            (name, value)
            for name, value in scope.get("headers", [])
            if name.lower() not in {b"content-encoding", b"content-length", b"transfer-encoding"}
        ]
        headers.append((b"content-length", str(len(body)).encode("ascii")))
        delivered = False

        async def receive_decoded() -> Message:
            nonlocal delivered, pending_message
            if delivered:
                if pending_message is not None:
                    message, pending_message = pending_message, None
                    return message
                return await receive()
            delivered = True
            return {"type": "http.request", "body": body}

        await self._call_app({**scope, "headers": headers}, receive_decoded, send)

    async def _call_app(self, scope: Message, receive: Receive, send: Send) -> None:
        if not self.compress_responses:
            await self.app(scope, receive, send)
            return

        head_request = scope["method"] == "HEAD"
        encoding, identity_allowed = _negotiate(
            scope.get("headers", []), self.response_encodings
        )
        start: Message | None = None

        async def send_encoded(message: Message) -> None:
            nonlocal start
            if message["type"] == "http.response.start" and _eligible(message):
                start = message
                return

            if start is None:
                await send(message)
                return

            if message["type"] not in {
                "http.response.body",
                "http.response.pathsend",
                "http.response.zerocopysend",
            }:
                # Extensions can require the start event to precede their message.
                head, start = start, None
                await send(head)
                await send(message)
                return

            head, start = start, None
            body = message.get("body", b"")
            if message["type"] != "http.response.body" or message.get("more_body"):
                await send(head)
                await send(message)
                return

            headers = head.get("headers", [])
            body_size = len(body)
            if head_request and not body:
                body_size = _content_length(headers)
            if body_size == 0:
                await send(head)
                await send(message)
                return

            headers = _vary(headers)
            if encoding is None and not identity_allowed:
                if body:
                    await _plain_error(
                        send,
                        406,
                        b"No acceptable response encoding",
                        [(b"vary", b"Accept-Encoding")],
                        head_request=head_request,
                    )
                    return
                headers = _without_transform_headers(headers)
            if encoding is not None and (
                body_size is None
                or body_size >= self.min_response_size
                or not identity_allowed
            ):
                if head_request:
                    # Without a body, HEAD cannot distinguish a buffered GET
                    # from a stream, so its content encoding is also unknown.
                    headers = _without_transform_headers(headers)
                    if body:
                        headers.append((b"content-encoding", encoding.encode("ascii")))
                    await send({**head, "headers": headers})
                    await send({**message, "body": b""})
                    return
                if not self._response_slots.acquire(blocking=False):
                    if identity_allowed:
                        await send({**head, "headers": headers})
                        await send(message)
                        return
                    await _plain_error(
                        send,
                        503,
                        b"Too many in-flight codec operations",
                        [(b"vary", b"Accept-Encoding")],
                    )
                    return
                try:
                    body = await _native.compress(body, encoding, self.zstd_level)
                    headers = _without_transform_headers(headers)
                    headers.extend(
                        [
                            (b"content-encoding", encoding.encode("ascii")),
                            (b"content-length", str(len(body)).encode("ascii")),
                        ]
                    )
                    message = {**message, "body": body}
                    await send({**head, "headers": headers})
                    await send(message)
                finally:
                    self._response_slots.release()
                return
            await send({**head, "headers": headers})
            await send({**message, "body": b""} if head_request else message)

        await self.app(scope, receive, send_encoded)


def _eligible(message: Message) -> bool:
    status = message["status"]
    if status < 200 or status in {204, 205, 206, 304} or message.get("trailers"):
        return False
    headers = message.get("headers", [])
    if any(name.lower() in _SKIP_HEADERS for name, _ in headers):
        return False
    if b"no-transform" in _tokens(headers, b"cache-control"):
        return False
    return not any(
        value.partition(b";")[0].strip().lower() == b"text/event-stream"
        for value in _header_values(headers, b"content-type")
    )
