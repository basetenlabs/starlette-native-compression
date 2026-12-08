import asyncio
import random

import brotli
import pytest
from starlette_native_compression import _native

TEXT = b"Starlette and FastAPI can share an ASGI middleware. " * 2000
# Deterministic incompressible data, which the encoder stores in uncompressed metablocks.
NOISE = random.Random(0).randbytes(200_000)
CASES = [
    pytest.param(b"", 22, id="empty"),
    pytest.param(TEXT[:100], 22, id="small"),
    pytest.param(TEXT, 10, id="text-small-window"),
    pytest.param(TEXT, 22, id="text"),
    pytest.param(TEXT, 24, id="text-large-window"),
    pytest.param(NOISE, 22, id="uncompressed-metablocks"),
]


def decode(encoded, limit):
    async def run():
        return await _native.decompress(encoded, "br", limit)

    return asyncio.run(run())


@pytest.mark.parametrize("data,lgwin", CASES)
def test_valid_stream_roundtrip(data, lgwin):
    encoded = brotli.compress(data, lgwin=lgwin)

    assert decode(encoded, len(data)) == data


@pytest.mark.parametrize("data,lgwin", CASES)
def test_output_limit_is_inclusive(data, lgwin):
    encoded = brotli.compress(data, lgwin=lgwin)

    assert decode(encoded, len(data)) == data
    if data:
        with pytest.raises(_native.OutputLimitExceeded):
            decode(encoded, len(data) - 1)


@pytest.mark.parametrize("data,lgwin", CASES)
@pytest.mark.parametrize("fraction", [0.5, 0.999], ids=["half", "last-byte"])
def test_truncated_stream_is_rejected(data, lgwin, fraction):
    encoded = brotli.compress(data, lgwin=lgwin)

    with pytest.raises(_native.DecodeError):
        decode(encoded[: int(len(encoded) * fraction)], len(data))


@pytest.mark.parametrize(
    "suffix", [b"extra", brotli.compress(b"second stream")], ids=["junk", "stream"]
)
def test_data_after_stream_end_is_rejected(suffix):
    encoded = brotli.compress(TEXT)

    with pytest.raises(_native.DecodeError):
        decode(encoded + suffix, len(TEXT) + len(TEXT))
