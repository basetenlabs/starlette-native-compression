# Starlette Native Compression

ASGI middleware for gzip, Zstandard (`zstd`), and Brotli (`br`) request
decompression and response compression. Install the wheel with pip and add the
same middleware to a Starlette or FastAPI app.

```sh
pip install starlette-native-compression
```

Wheels are also available from [GitHub Releases](https://github.com/michaelfeil/starlette-native-compression/releases).

```python
from fastapi import FastAPI
from starlette_native_compression import CompressionMiddleware

app = FastAPI()
app.add_middleware(CompressionMiddleware)
```

For Starlette, use the same `add_middleware` call on a
`starlette.applications.Starlette` instance. To enable only request
decompression, pass `compress_responses=False`. To enable only response
compression, pass `decompress_requests=False`.

## Request decompression

Set `Content-Encoding` to `gzip`, `zstd`, or `br` when sending a compressed
request. The middleware decodes a single content coding before the application
reads the body and updates `Content-Length`. It accepts request bodies that
arrive in multiple chunks and buffers them up to the configured limits.
The default limits are 16 MiB for the compressed body and 64 MiB for the
decoded body. Set `max_compressed_size` and `max_decoded_size` in bytes to
change them. Limit violations return 413, malformed compressed bodies return
400, and unsupported or stacked encodings return 415.

If your app verifies a signature or digest over the encoded request body,
perform that check before this middleware decodes it.

## Response compression

The middleware negotiates one encoding using `Accept-Encoding` and adds
`Vary: Accept-Encoding` to eligible responses. Use `encodings` to restrict codecs
in both directions and set server preference for equally weighted response
encodings. The default preference order is `("zstd", "br", "gzip")`.

The first release compresses single-body ASGI responses. The default minimum
size is 1 KiB, configurable with `min_response_size`. The size threshold is
bypassed when a client requires a supported encoding and disallows identity.
For an eligible single-body response, the middleware returns 406 if the client
explicitly disallows identity and offers no supported encoding. Streaming
responses, server-sent events, file-send extensions, partial responses, and
responses that already have a content encoding pass through. Responses that
carry a digest or specify `Cache-Control: no-transform` also pass through.

## Runtime

The package targets CPython 3.10+ on an `asyncio` event loop. The PyO3 extension
uses `pyo3-async-runtimes` to expose Python awaitables. Tokio starts lazily in
each process when the first codec call runs. Its bounded blocking thread pool
runs the codecs outside Python's GIL. With a pre-fork server, invoke the codecs
in the workers after the fork.

## Development

```sh
pip install maturin pytest httpx starlette fastapi brotli zstandard
maturin develop --locked
pytest
```
