# Starlette Native Compression

ASGI middleware for gzip, Zstandard (`zstd`), and Brotli (`br`) request
decompression and response compression. Install the wheel with pip and add the
same middleware to a Starlette or FastAPI app.

```sh
pip install starlette-native-compression
```

CPython 3.9 uses a `cp39-abi3` wheel. CPython 3.10 and newer select the
`cp310-abi3` wheel on supported platforms. Wheels are also available from
[GitHub Releases](https://github.com/basetenlabs/starlette-native-compression/releases).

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

Use `request_encodings` to choose which request codecs to accept and
`response_encodings` to choose which response codecs to offer.

```python
app.add_middleware(
    CompressionMiddleware,
    request_encodings=("gzip",),
    response_encodings=("zstd", "br"),
)
```

Both options default to `("zstd", "br", "gzip")`. To migrate an existing
`encodings=` configuration, pass the same list to both options.

## Request decompression

Set `Content-Encoding` to `gzip`, `zstd`, or `br` when sending a compressed
request. The middleware decodes a single content coding before the application
reads the body and updates `Content-Length`. It accepts request bodies that
arrive in multiple chunks and buffers them up to the configured limits.
The default limits are 16 MiB for the compressed body and 64 MiB for the
decoded body. Set `max_compressed_size` and `max_decoded_size` in bytes to
change them. Limit violations return 413, malformed compressed bodies return
400, and unsupported or stacked encodings return 415.
Brotli request decoding accepts the standard format and rejects the large-window
extension to bound decoder memory.

If your app verifies a signature or digest over the encoded request body,
perform that check before this middleware decodes it.

## Response compression

The middleware negotiates one encoding using `Accept-Encoding` and adds
`Vary: Accept-Encoding` to eligible responses. The order of the configured
response codecs determines server preference when the client gives them equal
weights.

To set the Zstandard response compression level, use
`app.add_middleware(CompressionMiddleware, zstd_level=1)`. The default is 3.
Negative levels favor speed, and higher positive levels favor smaller responses.

The middleware compresses single-body ASGI responses. The default minimum
size is 1 KiB, configurable with `min_response_size`. The size threshold is
bypassed when a client requires a supported encoding and disallows identity.
For an eligible single-body response, the middleware returns 406 if the client
explicitly disallows identity and offers no supported encoding. Eligible HEAD
responses negotiate headers without compressing a body. When the matching GET
could be compressed, HEAD omits representation metadata it cannot determine,
such as the compressed length.

Streaming responses, server-sent events, file-send extensions, partial responses, and
responses that already have a content encoding pass through. Once the app
sends a body event with `more_body=True`, the middleware forwards that event
and awaits the downstream send before the producer continues. SSE headers
pass through immediately. For other eligible responses, headers may wait
until the first body event. Responses carrying a digest or HTTP message
signature also pass through. Set `Cache-Control: no-transform` on sensitive
responses that combine secrets with user-controlled text.

## Runtime

The package targets CPython 3.9+ on an `asyncio` event loop. The PyO3 extension
uses `pyo3-async-runtimes` to expose Python awaitables. Tokio starts lazily in
each process when the first codec call runs. A lazy semaphore shared by
compression and decompression admits up to eight codec jobs per process,
limited by the available CPU count. Calls waiting for a slot can be cancelled.
Once a job has been submitted, it holds its slot until the worker exits.
Each middleware instance admits up to 16 compressed requests and 16 response
compressions at a time. Set `max_in_flight` to tune each limit for the process
memory budget. A compressed request takes a slot before the middleware reads
its body and keeps it until the app returns. If the peer disconnects while
decompression is pending, the request slot is released and queued native
decode work is cancelled; already-running native work retains its codec slot
until completion. At capacity the middleware returns 503.
A compressed response keeps its slot until its final ASGI send returns.
When all response slots are in use, the middleware sends the original body
if the client accepts identity or returns 503 if encoding is required.
ASGI server buffers, model allocations, and workers finishing cancelled jobs
also contribute to process memory. The codecs run outside
Python's GIL. The runtime joins blocking workers before the interpreter
finalizes. With a pre-fork server, invoke the codecs in the workers after the
fork.

Your application chooses its Starlette or FastAPI version. FastAPI smoke tests
with `starlette-native-compression` 0.1.5 passed on Starlette `0.14.2`, `0.27.0`,
`0.38.6`, `0.47.3`, `0.49.3`, `1.7.0`, and `1.10.0`.

## Zstandard benchmark

The benchmark swaps the compression call in the same Starlette middleware
between the published `cp310-abi3` wheel and `asyncio.to_thread` with Python's
native `zstandard` binding. Both use Zstandard 1.6.0 at level 3 and eight
warmed compression workers. The in-process benchmark runs on CPython 3.12.10
on an AMD EPYC 9575F host, with 16 concurrent requests and five trials of
6,400 responses per workload.

Each cell shows **Tokio / Python thread pool**. Throughput is the median
across trials.

| Response body / headers | Responses/s | Event-loop CPU | p95 timer lag | Sampled GIL occupancy |
| --- | ---: | ---: | ---: | ---: |
| 4.1 KiB / 176 B | 51.6k / 34.5k | 66% / 76% | 0.18 / 0.12 ms | 67% / 75% |
| 4.1 KiB / 32.5 KiB | 33.9k / 25.5k | 77% / 82% | 0.33 / 0.19 ms | 72% / 79% |
| 539 KiB / 178 B | 5.79k / 6.21k | 11% / 20% | 1.38 / 0.35 ms | 29% / 32% |
| 539 KiB / 32.5 KiB | 5.71k / 5.97k | 17% / 27% | 1.41 / 0.44 ms | 33% / 39% |

Tokio handled 33–50% more responses per second on the smaller body and
used less event-loop CPU across all four workloads. The Python pool had
lower timer lag in all four cases and higher throughput on the larger body.
On the same CPython 3.12 interpreter, throughput for the published
`cp39-abi3` wheel was within 1% of the `cp310-abi3` wheel in every workload.

Event-loop CPU is CPU time on the asyncio thread as a share of elapsed time.
Timer lag measures scheduling delay for a 1 ms callback. GIL occupancy is
the share of ticks with a visible GIL holder in a separate three-second,
100 Hz profiling run. Header size affects ASGI handling, and the codecs
produced equal compressed sizes for each body.
[GIL sampling method](https://github.com/benfred/py-spy#how-does-gil-detection-work)

## Development

```sh
pip install maturin pytest httpx starlette fastapi brotli zstandard
maturin develop --locked
pytest
cargo test --locked
```
