import asyncio
import gzip
from contextlib import nullcontext

import pytest
from starlette_native_compression import CompressionMiddleware, _native


async def exchange(app, headers, receive):
    messages = []

    async def send(message):
        messages.append(message)

    await app({"type": "http", "method": "POST", "headers": headers}, receive, send)
    return messages


@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize("block_in_app", [False, True])
def test_gate_precedes_body_collection_and_recovers(cancel, block_in_app):
    async def run():
        entered, resume = asyncio.Event(), asyncio.Event()

        async def receive():
            return {"type": "http.request", "body": gzip.compress(b"sample")}

        async def blocked():
            entered.set()
            await resume.wait()
            return await receive()

        async def unused():
            pytest.fail("read body despite saturation")

        async def echo(scope, receive, send):
            assert (b"transfer-encoding", b"chunked") not in scope["headers"]
            assert (await receive())["body"] == b"sample"
            if block_in_app and not entered.is_set():
                entered.set()
                await resume.wait()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        middleware = CompressionMiddleware(echo, max_in_flight=1)
        headers = [(b"content-encoding", b"gzip"), (b"transfer-encoding", b"chunked")]
        first = asyncio.create_task(
            exchange(middleware, headers, receive if block_in_app else blocked)
        )
        await asyncio.wait_for(entered.wait(), 2)
        assert (await exchange(middleware, headers, unused))[0]["status"] == 503
        if cancel:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
        else:
            resume.set()
            assert (await first)[0]["status"] == 200
        assert (await exchange(middleware, headers, receive))[0]["status"] == 200

    asyncio.run(run())


@pytest.mark.parametrize(
    "stall, error",
    [
        pytest.param("codec", asyncio.CancelledError, id="codec-cancelled"),
        pytest.param("send", None, id="send-complete"),
        pytest.param("send", asyncio.CancelledError, id="send-cancelled"),
        pytest.param("send", OSError, id="send-error"),
    ],
)
def test_response_overload_respects_identity_and_recovers(monkeypatch, stall, error):
    async def run():
        entered = asyncio.Event()
        resume = asyncio.get_running_loop().create_future()

        async def pause_at(stage):
            if stage == stall and not entered.is_set():
                entered.set()
                await resume

        async def compress(body, encoding, zstd_level=3):
            await pause_at("codec")
            return gzip.compress(body)

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 201, "headers": []})
            await send({"type": "http.response.body", "body": b"sample"})

        async def send(message):
            if message["type"] == "http.response.body":
                await pause_at("send")

        monkeypatch.setattr(_native, "compress", compress)
        middleware = CompressionMiddleware(app, min_response_size=0, max_in_flight=1)
        headers = [(b"accept-encoding", b"gzip")]
        scope = {"type": "http", "method": "POST", "headers": headers}
        first = asyncio.create_task(middleware(scope, None, send))
        await asyncio.wait_for(entered.wait(), 2)

        head, body = await exchange(middleware, headers, None)
        assert head["status"] == 201 and body["body"] == b"sample"
        assert (b"vary", b"Accept-Encoding") in head["headers"]
        only_gzip = [(b"accept-encoding", b"gzip, identity;q=0")]
        assert (await exchange(middleware, only_gzip, None))[0]["status"] == 503

        if error is asyncio.CancelledError:
            first.cancel()
        elif error is OSError:
            resume.set_exception(OSError("connection closed"))
        else:
            resume.set_result(None)
        with pytest.raises(error) if error else nullcontext():
            await first

        head, body = await exchange(middleware, headers, None)
        assert (b"content-encoding", b"gzip") in head["headers"]
        assert gzip.decompress(body["body"]) == b"sample"

    asyncio.run(run())


def test_disconnect_during_request_decode_releases_admission(monkeypatch):
    async def run():
        decoding = asyncio.Event()
        cancelled = asyncio.Event()
        disconnect = asyncio.Event()
        original = _native.decompress

        async def stalled(body, encoding, limit):
            decoding.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        async def echo(scope, receive, send):
            assert (await receive())["body"] == b"sample"
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        middleware = CompressionMiddleware(echo, max_in_flight=1)
        headers = [(b"content-encoding", b"gzip")]
        delivered = False

        async def receive():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": gzip.compress(b"sample")}
            await disconnect.wait()
            return {"type": "http.disconnect"}

        monkeypatch.setattr(_native, "decompress", stalled)
        first = asyncio.create_task(exchange(middleware, headers, receive))
        try:
            await asyncio.wait_for(decoding.wait(), 2)
            disconnect.set()
            assert await asyncio.wait_for(asyncio.shield(first), 1) == []
            assert cancelled.is_set()
        finally:
            if not first.done():
                first.cancel()
                await asyncio.gather(first, return_exceptions=True)

        monkeypatch.setattr(_native, "decompress", original)
        delivered = False
        disconnect.clear()
        assert (await exchange(middleware, headers, receive))[0]["status"] == 200

    asyncio.run(run())


def test_cancelling_request_during_decode_cleans_up_receive(monkeypatch):
    async def run():
        decoding = asyncio.Event()
        decoder_cancelled = asyncio.Event()
        monitoring = asyncio.Event()
        monitor_cancelled = asyncio.Event()

        async def stalled(body, encoding, limit):
            decoding.set()
            try:
                await asyncio.Future()
            finally:
                decoder_cancelled.set()

        delivered = False

        async def receive():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": gzip.compress(b"sample")}
            monitoring.set()
            try:
                await asyncio.Future()
            finally:
                monitor_cancelled.set()

        async def app(scope, receive, send):
            pytest.fail("cancelled decode reached application")

        monkeypatch.setattr(_native, "decompress", stalled)
        middleware = CompressionMiddleware(app, max_in_flight=1)
        headers = [(b"content-encoding", b"gzip")]
        first = asyncio.create_task(exchange(middleware, headers, receive))
        try:
            await asyncio.wait_for(decoding.wait(), 2)
            await asyncio.wait_for(monitoring.wait(), 2)
        finally:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
        assert decoder_cancelled.is_set()
        assert monitor_cancelled.is_set()

    asyncio.run(run())


def test_decode_finishes_before_disconnect_without_concurrent_receive(monkeypatch):
    async def run():
        monitoring = asyncio.Event()
        monitor_finished = asyncio.Event()
        disconnect = asyncio.Event()
        original = _native.decompress
        delivered = False
        receiving = False

        async def receive():
            nonlocal delivered, receiving
            assert not receiving
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": gzip.compress(b"sample")}
            receiving = True
            monitoring.set()
            try:
                await disconnect.wait()
                return {"type": "http.disconnect"}
            finally:
                receiving = False
                monitor_finished.set()

        async def decode(body, encoding, limit):
            await monitoring.wait()
            return await original(body, encoding, limit)

        monkeypatch.setattr(_native, "decompress", decode)

        async def app(scope, receive, send):
            assert monitor_finished.is_set()
            assert (await receive())["body"] == b"sample"
            disconnect.set()
            assert (await receive())["type"] == "http.disconnect"
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        middleware = CompressionMiddleware(app)
        headers = [(b"content-encoding", b"gzip")]
        assert (await exchange(middleware, headers, receive))[0]["status"] == 200

    asyncio.run(run())
