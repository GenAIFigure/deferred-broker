"""Reading a vendor answer holds about twice the limit at most, however it is fragmented.

The decoded body is collected in one buffer that never grows past the limit plus one
byte, so many small reads or many small decoder outputs cost no more than one large read.
The bound measured here is the read alone (``_read_capped``), the part the limit governs:
at most twice the limit for the buffer while it grows, plus one input step and the
decoder state.
"""

from __future__ import annotations

import gzip
import tracemalloc
import zlib

import httpx
import pytest

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError

KIB = 1024
LIMIT = 64 * KIB
URL = "https://vendor.example/r"
# One 64 KiB input step, the zlib state and the httpx objects of one response.
FIXED = 256 * KIB
HEAD = b'{"id": "resp_1", "pad": "'


def answer_of(size: int) -> bytes:
    """A JSON answer of exactly ``size`` bytes that does not compress well."""
    filler = bytes(33 + (i * 7919) % 90 for i in range(size - len(HEAD) - 2))
    filler = filler.replace(b'"', b"a").replace(b"\\", b"b")
    return HEAD + filler + b'"}'


class Parts(httpx.AsyncByteStream):
    def __init__(self, data: bytes, chunk: int) -> None:
        self.data = data
        self.chunk = chunk

    async def __aiter__(self):
        for start in range(0, len(self.data), self.chunk):
            yield self.data[start : start + self.chunk]


async def read_peak(body: bytes, coding: str | None, chunk: int) -> tuple[int, bytes]:
    headers = {"content-encoding": coding} if coding else {}

    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Parts(body, chunk), headers=headers)

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client,
        client.stream("GET", URL) as response,
    ):
        tracemalloc.start()
        try:
            raw = await vendor_http._read_capped(response, LIMIT)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    return peak, bytes(raw)


def stored_gzip(data: bytes) -> bytes:
    packer = zlib.compressobj(0, zlib.DEFLATED, 31)
    return packer.compress(data) + packer.flush()


@pytest.mark.parametrize(
    ("coding", "encode"),
    [
        pytest.param(None, lambda data: data, id="identity"),
        pytest.param("gzip", stored_gzip, id="gzip stored"),
        pytest.param("gzip", gzip.compress, id="gzip"),
    ],
)
async def test_an_answer_at_the_limit_in_one_byte_reads_stays_within_twice_the_limit(
    coding, encode
):
    body = answer_of(LIMIT)
    peak, raw = await read_peak(encode(body), coding, 1)
    assert raw == body
    # One list entry per one-byte fragment held about 50 times the answer.
    assert peak < 2 * LIMIT + FIXED, f"peak {peak / KIB:.0f} KiB for a {LIMIT // KIB} KiB limit"


async def test_empty_decoder_output_in_one_byte_reads_stays_within_the_bound():
    packer = zlib.compressobj(6, zlib.DEFLATED, 31)
    body = answer_of(LIMIT // 2)
    packed = packer.compress(body) + packer.flush(zlib.Z_SYNC_FLUSH)
    packed += b"\x00\x00\x00\xff\xff" * (LIMIT // 5) + packer.flush()
    peak, raw = await read_peak(packed, "gzip", 1)
    assert raw == body
    assert peak < 2 * LIMIT + FIXED, f"peak {peak / KIB:.0f} KiB"


async def test_an_answer_over_the_limit_in_one_byte_reads_is_refused_within_the_bound():
    body = answer_of(LIMIT + 1)
    for coding, packed in ((None, body), ("gzip", stored_gzip(body))):
        tracemalloc.start()
        try:
            with pytest.raises(ProviderError) as caught:
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(
                        lambda request, packed=packed, coding=coding: httpx.Response(
                            200,
                            stream=Parts(packed, 1),
                            headers={"content-encoding": coding} if coding else {},
                        )
                    )
                ) as client:
                    await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert caught.value.oversized and caught.value.vendor_id == "resp_1"
        assert peak < 2 * LIMIT + FIXED, f"{coding}: peak {peak / KIB:.0f} KiB"
