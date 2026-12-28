import asyncio
import gzip
import subprocess
import sys
from pathlib import Path

import brotli
import httpx
import pytest
import zstandard
from fastapi import FastAPI
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import (
    FileResponse,
    PlainTextResponse,
    Response,
    StreamingResponse,
)
from starlette.routing import Route
from starlette_native_compression import CompressionMiddleware, _native

DATA = b"Starlette and FastAPI can share an ASGI middleware. " * 32
CODECS = {
    "gzip": (gzip.compress, gzip.decompress),
    "br": (brotli.compress, brotli.decompress),
    "zstd": (
        lambda data: zstandard.ZstdCompressor().compress(data),
        lambda data: zstandard.ZstdDecompressor().stream_reader(data).read(),
    ),
}


def starlette_app(**kwargs):
    async def echo(request):
        assert "content-encoding" not in request.headers
        assert "transfer-encoding" not in request.headers
        body = await request.body()
        assert request.headers["content-length"] == str(len(body))
        return PlainTextResponse(body, headers={"Vary": "Origin", "ETag": '"plain"'})

    app = Starlette(routes=[Route("/", echo, methods=["POST"])])
    app.add_middleware(CompressionMiddleware, **kwargs)
    return app


@pytest.mark.parametrize("encoding", CODECS)
def test_compressed_request_and_response(encoding):
    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=starlette_app()), base_url="http://test"
        ) as client:
            compress, _ = CODECS[encoding]
            encoded = compress(DATA)

            async def chunks():
                yield encoded[:5]
                yield encoded[5:]

            result = await client.post(
                "/",
                content=chunks(),
                headers={
                    "Content-Encoding": encoding.upper(),
                    "Accept-Encoding": encoding,
                },
            )
            assert result.status_code == 200
            assert result.content == DATA
            assert result.headers["content-encoding"] == encoding
            assert set(result.headers["vary"].lower().split(", ")) == {
                "origin",
                "accept-encoding",
            }
            assert "etag" not in result.headers

    asyncio.run(run())


@pytest.mark.parametrize("encoding", CODECS)
@pytest.mark.parametrize(
    "kind,status", [("bad", 400), ("over_limit", 413), ("truncated", 400)]
)
def test_request_errors(encoding, kind, status):
    async def run():
        compress, _ = CODECS[encoding]
        if kind == "bad":
            encoded = b"invalid"
        elif kind == "truncated":
            encoded = compress(DATA)[:-1]
        else:
            encoded = compress(DATA)
        options = {"max_decoded_size": 10} if kind == "over_limit" else {}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=starlette_app(**options)),
            base_url="http://test",
        ) as client:
            result = await client.post(
                "/", content=encoded, headers={"Content-Encoding": encoding}
            )
            assert result.status_code == status

    asyncio.run(run())


def test_request_encoding_and_wire_limit():
    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=starlette_app(max_compressed_size=12)),
            base_url="http://test",
        ) as client:
            for coding in ("deflate", "gzip, br"):
                result = await client.post(
                    "/", content=DATA, headers={"Content-Encoding": coding}
                )
                assert result.status_code == 415
                assert result.headers["accept-encoding"] == "zstd, br, gzip"
            result = await client.post(
                "/", content=gzip.compress(DATA), headers={"Content-Encoding": "gzip"}
            )
            assert result.status_code == 413

    asyncio.run(run())


@pytest.mark.parametrize(
    "accept,expected,status",
    [
        ("gzip;q=0.9, zstd;q=0.2", "gzip", 200),
        ("gzip;q=0, *;q=0.5", "zstd", 200),
        ("gzip;q=0.5, identity;q=1", None, 200),
        ("gzip;q=0, zstd;q=0, br;q=0", None, 200),
        ("gzip;q=2", None, 200),
        ("", None, 200),
        ("*;q=0", None, 406),
        ("*;q=0, identity;q=1", None, 200),
    ],
)
def test_negotiation(accept, expected, status):
    async def run():
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=starlette_app()),
                base_url="http://test",
            ) as client,
            client.stream(
                "POST", "/", content=DATA, headers={"Accept-Encoding": accept}
            ) as response,
        ):
            assert response.status_code == status
            assert response.headers.get("content-encoding") == expected
            assert "accept-encoding" in response.headers["vary"].lower()
            wire = b"".join([chunk async for chunk in response.aiter_raw()])
            assert len(wire) == int(response.headers["content-length"])
            if expected:
                _, decompress = CODECS[expected]
                assert decompress(wire) == DATA
            elif status == 200:
                assert wire == DATA
                assert response.headers["etag"] == '"plain"'

    asyncio.run(run())


@pytest.mark.parametrize("argument", ["request_encodings", "response_encodings"])
@pytest.mark.parametrize("value", [(), ("gzip", "deflate")])
def test_invalid_side_specific_encodings_rejected(argument, value):
    with pytest.raises(ValueError, match=argument):
        CompressionMiddleware(Starlette(), **{argument: value})


@pytest.mark.parametrize(
    "options,request_codec,response_codec,rejected,accepted",
    [
        (
            {"request_encodings": ("gzip",), "response_encodings": ("br", "zstd")},
            "gzip",
            "br",
            "zstd",
            "gzip",
        ),
        ({"request_encodings": ("gzip",)}, "gzip", "zstd", "zstd", "gzip"),
        (
            {"response_encodings": ("gzip", "zstd")},
            "br",
            "gzip",
            "deflate",
            "zstd, br, gzip",
        ),
        ({}, "br", "zstd", "deflate", "zstd, br, gzip"),
    ],
)
def test_directional_encodings(
    options, request_codec, response_codec, rejected, accepted
):
    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=starlette_app(**options)),
            base_url="http://test",
        ) as client:
            result = await client.post(
                "/",
                content=CODECS[request_codec][0](DATA),
                headers={
                    "Content-Encoding": request_codec,
                    "Accept-Encoding": "gzip, br, zstd",
                },
            )
            assert result.status_code == 200
            assert result.content == DATA
            assert result.headers["content-encoding"] == response_codec

            unsupported = await client.post(
                "/",
                content=DATA,
                headers={"Content-Encoding": rejected},
            )
            assert unsupported.status_code == 415
            assert unsupported.headers["accept-encoding"] == accepted

    asyncio.run(run())


def test_shared_encodings_option_is_removed():
    with pytest.raises(TypeError, match="encodings"):
        CompressionMiddleware(Starlette(), encodings=("gzip",))


def test_zstd_response_level():
    payload = DATA * 128

    async def response_wire(**kwargs):
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=starlette_app(**kwargs)),
                base_url="http://test",
            ) as client,
            client.stream(
                "POST", "/", content=payload, headers={"Accept-Encoding": "zstd"}
            ) as response,
        ):
            assert response.headers["content-encoding"] == "zstd"
            wire = b"".join([chunk async for chunk in response.aiter_raw()])
            assert CODECS["zstd"][1](wire) == payload
            return wire

    async def run():
        default = await response_wire()
        assert await response_wire(zstd_level=3) == default
        assert await response_wire(zstd_level=-5) != default

    asyncio.run(run())


@pytest.mark.parametrize(
    "zstd_level",
    [
        True,
        3.5,
        _native.ZSTD_LEVEL_BOUNDS[0] - 1,
        _native.ZSTD_LEVEL_BOUNDS[1] + 1,
    ],
)
def test_invalid_zstd_level_rejected(zstd_level):
    with pytest.raises(ValueError, match="zstd_level"):
        CompressionMiddleware(Starlette(), zstd_level=zstd_level)


@pytest.mark.parametrize("head_has_body", [True, False])
@pytest.mark.parametrize(
    "accept,body,expected",
    [
        ("gzip", DATA, "gzip"),
        ("br", DATA, "br"),
        ("zstd", DATA, "zstd"),
        ("identity", DATA, None),
        ("gzip", b"small", None),
        ("gzip, identity;q=0", b"small", "gzip"),
    ],
)
def test_head_metadata(monkeypatch, head_has_body, accept, body, expected):
    compress = _native.compress
    calls = []

    def record_compression(data, encoding, zstd_level=3):
        calls.append(encoding)
        return compress(data, encoding, zstd_level)

    monkeypatch.setattr(_native, "compress", record_compression)

    async def endpoint(request):
        return PlainTextResponse(
            body if request.method != "HEAD" or head_has_body else b"",
            headers={
                "Content-Length": str(len(body)),
                "ETag": '"plain"',
                "Vary": "Origin",
            },
        )

    app = Starlette(routes=[Route("/", endpoint)])
    app.add_middleware(CompressionMiddleware)

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            headers = {"Accept-Encoding": accept}
            get = await client.get("/", headers=headers)
            head = await client.head("/", headers=headers)
        assert get.status_code == head.status_code == 200
        assert get.content == body
        assert head.content == b""
        assert head.headers["vary"] == get.headers["vary"]
        assert "accept-encoding" in head.headers["vary"].lower()
        assert get.headers.get("content-encoding") == expected
        assert head.headers.get("content-encoding") == (
            expected if head_has_body else None
        )
        assert calls == ([expected] if expected else [])
        if expected:
            assert "content-length" not in head.headers
            assert "etag" not in head.headers
        else:
            assert head.headers["content-length"] == get.headers["content-length"]
            assert head.headers["etag"] == get.headers["etag"]

    asyncio.run(run())


def test_head_does_not_infer_encoding_from_file_length(tmp_path):
    path = tmp_path / "sample.txt"
    path.write_bytes(DATA * 128)

    async def endpoint(request):
        return FileResponse(path)

    app = Starlette(routes=[Route("/", endpoint)])
    app.add_middleware(CompressionMiddleware)

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            headers = {"Accept-Encoding": "gzip"}
            get = await client.get("/", headers=headers)
            head = await client.head("/", headers=headers)
        assert get.content == DATA * 128
        assert head.status_code == get.status_code == 200
        assert head.content == b""
        assert "content-encoding" not in get.headers
        assert "content-encoding" not in head.headers
        assert head.headers["content-type"] == get.headers["content-type"]

    asyncio.run(run())


@pytest.mark.parametrize("method", ["GET", "HEAD"])
@pytest.mark.parametrize("accept", ["identity", "br"])
@pytest.mark.parametrize(
    "headers,vary",
    [
        ({}, "Accept-Encoding"),
        ({"Vary": "Origin"}, "Origin, Accept-Encoding"),
        ({"Vary": "accept-encoding, Origin"}, "accept-encoding, Origin"),
        ({"Vary": "*"}, "*"),
        ({"Vary": "Origin", "Cache-Control": "no-transform"}, "Origin"),
    ],
)
def test_not_modified_preserves_vary(headers, vary, accept, method):
    modified = "Thu, 01 Jan 2026 00:00:00 GMT"

    async def endpoint(request):
        if request.headers.get("if-modified-since") == modified:
            return Response(status_code=304, headers=headers)
        return PlainTextResponse(DATA, headers={"Last-Modified": modified, **headers})

    app = Starlette(routes=[Route("/", endpoint)])
    app.add_middleware(CompressionMiddleware)

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            initial = await client.request(
                method, "/", headers={"Accept-Encoding": accept}
            )
            revalidated = await client.request(
                method,
                "/",
                headers={
                    "Accept-Encoding": accept,
                    "If-Modified-Since": initial.headers["last-modified"],
                },
            )
        assert (initial.status_code, revalidated.status_code) == (200, 304)
        assert revalidated.content == b""
        assert initial.headers["vary"] == vary
        assert revalidated.headers["vary"] == vary

    asyncio.run(run())


def test_fastapi_request_only():
    app = FastAPI()
    app.add_middleware(CompressionMiddleware, compress_responses=False)

    @app.post("/")
    async def echo(payload: dict[str, str]):
        return payload

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/",
                content=gzip.compress(b'{"message":"hello"}'),
                headers={
                    "Content-Type": "application/json",
                    "Content-Encoding": "gzip",
                    "Accept-Encoding": "gzip",
                },
            )
            assert result.status_code == 200
            assert result.json() == {"message": "hello"}
            assert "content-encoding" not in result.headers

    asyncio.run(run())


@pytest.mark.parametrize("method", ["GET", "HEAD"])
@pytest.mark.parametrize(
    "headers,status,streaming",
    [
        ({"Content-Encoding": "gzip"}, 200, False),
        ({"Cache-Control": "no-transform"}, 200, False),
        ({"Content-Digest": "sha-256=:AAAA:"}, 200, False),
        ({"Digest": "sha-256=example"}, 200, False),
        ({"Signature-Input": "sig=()"}, 200, False),
        ({"Signature": "sig=:AAAA:"}, 200, False),
        ({"Content-Range": "bytes 0-10/100"}, 206, False),
        ({"Content-Type": "text/event-stream; charset=utf-8"}, 200, False),
        ({}, 200, True),
    ],
)
def test_response_passthrough(headers, status, streaming, method):
    async def endpoint(request: Request):
        if streaming:
            return StreamingResponse(iter([DATA[:20], DATA[20:]]), headers=headers)
        return PlainTextResponse(DATA, status_code=status, headers=headers)

    app = Starlette(routes=[Route("/", endpoint)])
    app.add_middleware(CompressionMiddleware, min_response_size=0)

    async def run():
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
            client.stream(method, "/", headers={"Accept-Encoding": "br"}) as response,
        ):
            assert response.status_code == status
            assert response.headers.get("content-encoding") == headers.get(
                "Content-Encoding"
            )
            assert b"".join([chunk async for chunk in response.aiter_raw()]) == (
                DATA if method == "GET" else b""
            )

    asyncio.run(run())


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="uses Linux thread accounting"
)
def test_runtime_starts_on_first_use():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """import asyncio
from pathlib import Path

from starlette_native_compression import _native

assert len(list(Path('/proc/self/task').iterdir())) == 1

async def main():
    assert await _native.compress(b'data', 'gzip')
    assert len(list(Path('/proc/self/task').iterdir())) > 1

asyncio.run(main())
""",
        ],
        cwd=Path(__file__).parent,
        check=True,
    )


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="uses Linux CPU affinity"
)
def test_cancelled_codec_calls_allow_interpreter_shutdown():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """import asyncio
import os

from starlette_native_compression import _native

os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})

async def main():
    payload = b"example response" * 5000
    jobs = [_native.compress(payload, "zstd") for _ in range(12)]
    for job in jobs[1::2]:
        job.cancel()
    results = await asyncio.gather(*jobs, return_exceptions=True)
    for index, result in enumerate(results):
        if index % 2:
            assert isinstance(result, asyncio.CancelledError)
        else:
            assert await _native.decompress(result, "zstd", len(payload)) == payload

asyncio.run(main())
""",
        ],
        cwd=Path(__file__).parent,
        check=True,
        timeout=10,
    )


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="uses fork")
@pytest.mark.parametrize("warm_parent", [False, True])
def test_child_runtime_lifecycle(warm_parent):
    subprocess.run(
        [
            sys.executable,
            "-c",
            """import asyncio
import os
import sys

from starlette_native_compression import _native

async def roundtrip():
    payload = b"sample"
    encoded = await _native.compress(payload, "gzip")
    assert await _native.decompress(encoded, "gzip", len(payload)) == payload

warm_parent = sys.argv[1] == "True"
if warm_parent:
    asyncio.run(roundtrip())
pid = os.fork()
if pid == 0:
    try:
        asyncio.run(roundtrip())
    except RuntimeError as error:
        assert warm_parent and "belongs to the parent process" in str(error)
    else:
        assert not warm_parent
    sys.exit(0)
assert os.waitpid(pid, 0)[1] == 0
""",
            str(warm_parent),
        ],
        cwd=Path(__file__).parent,
        check=True,
        timeout=10,
    )
