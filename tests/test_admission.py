import asyncio
import gzip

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


def test_response_overload_respects_identity_and_recovers(monkeypatch):
    async def run():
        entered, resume = asyncio.Event(), asyncio.Event()

        async def compress(body, encoding):
            entered.set()
            await resume.wait()
            return gzip.compress(body)

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 201, "headers": []})
            await send({"type": "http.response.body", "body": b"sample"})

        monkeypatch.setattr(_native, "compress", compress)
        middleware = CompressionMiddleware(app, min_response_size=0, max_in_flight=1)
        headers = [(b"accept-encoding", b"gzip")]
        first = asyncio.create_task(exchange(middleware, headers, None))
        await asyncio.wait_for(entered.wait(), 2)
        head, body = await exchange(middleware, headers, None)
        assert head["status"] == 201 and body["body"] == b"sample"
        assert (b"vary", b"Accept-Encoding") in head["headers"]
        only_gzip = [(b"accept-encoding", b"gzip, identity;q=0")]
        assert (await exchange(middleware, only_gzip, None))[0]["status"] == 503
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        resume.set()
        head, body = await exchange(middleware, headers, None)
        assert (b"content-encoding", b"gzip") in head["headers"]
        assert gzip.decompress(body["body"]) == b"sample"

    asyncio.run(run())


@pytest.mark.parametrize("finish", ["complete", "cancel", "send_error"])
def test_response_admission_lasts_through_send(finish):
    async def run():
        sending, resume = asyncio.Event(), asyncio.Event()

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"example"})

        async def slow_send(message):
            if message["type"] == "http.response.body":
                sending.set()
                await resume.wait()
                if finish == "send_error":
                    raise OSError("connection closed")

        middleware = CompressionMiddleware(app, min_response_size=0, max_in_flight=1)
        headers = [(b"accept-encoding", b"gzip")]
        first = asyncio.create_task(
            middleware(
                {"type": "http", "method": "GET", "headers": headers}, None, slow_send
            )
        )
        await asyncio.wait_for(sending.wait(), 2)
        head, body = await exchange(middleware, headers, None)
        assert head["status"] == 200 and body["body"] == b"example"
        only_gzip = [(b"accept-encoding", b"gzip, identity;q=0")]
        assert (await exchange(middleware, only_gzip, None))[0]["status"] == 503
        if finish == "cancel":
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
        else:
            resume.set()
            if finish == "send_error":
                with pytest.raises(OSError):
                    await first
            else:
                await first
        head, body = await exchange(middleware, headers, None)
        assert (b"content-encoding", b"gzip") in head["headers"]
        assert gzip.decompress(body["body"]) == b"example"

    asyncio.run(run())
