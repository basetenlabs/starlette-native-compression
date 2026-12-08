# Starlette Native Compression

ASGI middleware for gzip, Zstandard (`zstd`), and Brotli (`br`) request
decompression and response compression. Install the wheel with pip and add the
same middleware to a Starlette or FastAPI app.

```sh
pip install starlette-native-compression
```

CPython 3.9 uses a `cp39-abi3` wheel. CPython 3.10 and newer select the
`cp310-abi3` wheel on supported platforms. Wheels are also available from
[GitHub Releases](https://github.com/michaelfeil/starlette-native-compression/releases).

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

The middleware compresses single-body ASGI responses. The default minimum
size is 1 KiB, configurable with `min_response_size`. The size threshold is
bypassed when a client requires a supported encoding and disallows identity.
For an eligible single-body response, the middleware returns 406 if the client
explicitly disallows identity and offers no supported encoding. Streaming
responses, server-sent events, file-send extensions, partial responses, and
responses that already have a content encoding pass through. Responses that
carry a digest or specify `Cache-Control: no-transform` also pass through.

## Runtime

The package targets CPython 3.9+ on an `asyncio` event loop. The PyO3 extension
uses `pyo3-async-runtimes` to expose Python awaitables. Tokio starts lazily in
each process when the first codec call runs. Starting in v0.1.2, a lazy
semaphore shared by compression and decompression admits up to eight codec
jobs per process, limited by the available CPU count. Calls waiting for a
slot can be cancelled.
Once a job has been submitted, it holds its slot until the worker exits.
Waiting calls still hold their input bytes in memory. The codecs run outside
Python's GIL. The runtime joins blocking workers before the interpreter
finalizes. With a pre-fork server, invoke the codecs in the workers after the
fork.

## Zstandard benchmark

This benchmark compared the v0.1.2 Tokio path with `asyncio.to_thread` and
Python's native `zstandard` binding behind the same Starlette middleware.
Both used Zstandard 1.6.0 at level 3, with eight warmed worker threads on an
AMD EPYC 9575F host running CPython 3.12. The driver ran in-process with
16 concurrent requests per trial, four trials, and 640 requests per trial.

Each cell shows **Tokio / Python thread pool**.

| Response body / headers | Responses/s | Event-loop CPU | p95 timer lag | Sampled GIL occupancy |
| --- | ---: | ---: | ---: | ---: |
| 4.1 KiB / 176 B | 32,514 / 34,576 | 61% / 76% | 0.12 / 0.12 ms | 45% / 66% |
| 4.1 KiB / 32.5 KiB | 21,219 / 24,214 | 64% / 79% | 0.18 / 0.19 ms | 54% / 74% |
| 539 KiB / 178 B | 5,235 / 6,057 | 12% / 18% | 1.33 / 0.36 ms | 11% / 16% |
| 539 KiB / 32.5 KiB | 5,025 / 5,814 | 17% / 25% | 1.40 / 0.46 ms | 14% / 25% |

Tokio used less event-loop CPU and had fewer GIL-held samples. The Python
pool delivered about 16% more throughput and lower timer lag on large bodies
at this concurrency. With one request in flight, both took about 1.14 ms
median for the large body.

Event-loop CPU is CPU time on the asyncio thread as a share of elapsed time.
Timer lag measures scheduling delay for a 1 ms callback. GIL occupancy is
the share of profiler samples with a visible GIL holder. Header sizes affect
ASGI handling. The codec compresses the body, and socket I/O is outside
the benchmark. [GIL sampling method](https://github.com/benfred/py-spy#how-does-gil-detection-work)

### v0.1.3 follow-up

The v0.1.3 build borrows immutable Python input bytes in the worker and
converts codec output to Python bytes when the bridge delivers it. Zstandard
compression uses a one-shot encoder for the buffered body.

A paired rerun with the same workload, 16 concurrent requests, and five
trials of 640 requests gave these results on the Python 3.10+ ABI.

| Response body / headers | Responses/s in v0.1.2 | Responses/s in v0.1.3 | Change |
| --- | ---: | ---: | ---: |
| 4.1 KiB / 176 B | 32,426 | 50,273 | +55% |
| 4.1 KiB / 32.5 KiB | 24,414 | 33,421 | +37% |
| 539 KiB / 178 B | 5,184 | 5,681 | +10% |
| 539 KiB / 32.5 KiB | 5,062 | 5,753 | +14% |

The small fixture grew from 1,367 to 1,406 compressed bytes. The large
fixture grew by three bytes. The p95 timer lag varied by case, rising
from 0.16 ms to 0.31 ms for the small body with large headers.

## Development

```sh
pip install maturin pytest httpx starlette fastapi brotli zstandard
maturin develop --locked
pytest
cargo test --locked
```
