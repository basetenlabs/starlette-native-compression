import asyncio

import pytest
from starlette_native_compression import CompressionMiddleware, _native


@pytest.mark.parametrize(
    "media_type", [b"application/octet-stream", b"text/event-stream"]
)
def test_stream_forwards_first_chunk_and_waits_for_downstream(monkeypatch, media_type):
    def unexpected_codec(*args):
        pytest.fail("stream entered the compression worker")

    monkeypatch.setattr(_native, "compress", unexpected_codec)

    async def run():
        received = []
        first_chunk = asyncio.Event()
        resume = asyncio.Event()
        finished = asyncio.Event()

        async def app(scope, receive, send):
            try:
                await send(
                    {
                        "type": "http.response.start",
                        "status": 201,
                        "headers": [(b"content-type", media_type)],
                    }
                )
                await send(
                    {"type": "http.response.body", "body": b"first", "more_body": True}
                )
                await send({"type": "http.response.body", "body": b"last"})
            finally:
                finished.set()

        async def send(message):
            received.append(message)
            if message.get("more_body"):
                first_chunk.set()
                await resume.wait()

        scope = {
            "type": "http",
            "method": "GET",
            "headers": [(b"accept-encoding", b"br")],
        }
        middleware = CompressionMiddleware(app, min_response_size=0)
        task = asyncio.create_task(middleware(scope, None, send))
        await asyncio.wait_for(first_chunk.wait(), 2)
        assert [message.get("body") for message in received] == [None, b"first"]
        assert received[0]["headers"] == [(b"content-type", media_type)]
        assert not finished.is_set()
        resume.set()
        await asyncio.wait_for(task, 2)
        assert received[-1]["body"] == b"last"

        received.clear()
        resume.clear()
        first_chunk.clear()
        finished.clear()
        task = asyncio.create_task(middleware(scope, None, send))
        await asyncio.wait_for(first_chunk.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()
        assert received[-1]["body"] == b"first"

    asyncio.run(run())


@pytest.mark.parametrize(
    "extension",
    ["http.response.pathsend", "http.response.zerocopysend", "http.response.push"],
)
def test_extension_follows_headers(extension, tmp_path):
    path = tmp_path / "example.txt"
    path.write_bytes(b"hello")

    async def run(event, scope):
        sent = []
        start = {"type": "http.response.start", "status": 200, "headers": []}
        events = [start, event]
        if extension == "http.response.push":
            events.append({"type": "http.response.body", "body": b"hello"})

        async def app(scope, receive, send):
            for message in events:
                await send(message)

        async def send(message):
            sent.append(message)

        await CompressionMiddleware(app)(scope, None, send)
        assert sent == events

    scope = {"type": "http", "method": "GET", "extensions": {extension: {}}}
    with path.open("rb") as file:
        options = {
            "http.response.pathsend": {"path": str(path)},
            "http.response.zerocopysend": {"file": file, "count": 5},
            "http.response.push": {"path": "/example.txt", "headers": []},
        }
        asyncio.run(run({"type": extension, **options[extension]}, scope))


def test_trailers_follow_unmodified_body():
    async def run():
        events = [
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [],
                "trailers": True,
            },
            {"type": "http.response.body", "body": b"data"},
            {"type": "http.response.trailers", "headers": [(b"x-count", b"1")]},
        ]
        sent = []

        async def app(scope, receive, send):
            for event in events:
                await send(event)

        async def send(event):
            sent.append(event)

        await CompressionMiddleware(app, min_response_size=0)(
            {
                "type": "http",
                "method": "GET",
                "headers": [(b"accept-encoding", b"gzip")],
                "extensions": {"http.response.trailers": {}},
            },
            None,
            send,
        )
        assert sent == events

    asyncio.run(run())
