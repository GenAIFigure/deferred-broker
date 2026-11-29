"""Compressed vendor answers are decoded within BROKER_VENDOR_MAX_RESPONSE_BYTES.

The broker reads the raw bytes and decodes them itself; no decompression step returns
more than the bytes left under the limit, so a small answer that would expand to
gigabytes is refused with a few times the limit allocated, whatever its chunking.
Only gzip and deflate are asked for and accepted.
"""

from __future__ import annotations

import gzip
import json
import tracemalloc
import zlib

import httpx
import pytest

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError

KIB = 1024
MIB = 1024 * KIB
LIMIT = 1 * MIB
URL = "https://vendor.example/r"


class Raw(httpx.AsyncByteStream):
    """Raw (still encoded) body bytes in chunks of ``chunk`` bytes."""

    def __init__(self, data: bytes, chunk: int) -> None:
        self.data = data
        self.chunk = chunk
        self.sent = 0

    async def __aiter__(self):
        for start in range(0, len(self.data), self.chunk):
            part = self.data[start : start + self.chunk]
            self.sent += len(part)
            yield part


def bomb(expanded_mib: int, wbits: int) -> bytes:
    """A compressed answer starting with a vendor id that expands past ``expanded_mib``.

    Built from one fully flushed block of a MiB of zeros repeated, so it costs
    milliseconds; the trailer checksum is wrong, which a reader that stops at the
    limit never reaches.
    """
    packer = zlib.compressobj(9, zlib.DEFLATED, wbits)
    head = packer.compress(b'{"id": "resp_bomb", "pad": "') + packer.flush(zlib.Z_FULL_FLUSH)
    block = packer.compress(bytes(MIB)) + packer.flush(zlib.Z_FULL_FLUSH)
    return head + block * expanded_mib + packer.flush()


GZIP_BOMB = bomb(1100, 31)  # about 1.1 MiB compressed, 1100 MiB expanded


def answer_with(body: bytes, coding: str | None, chunk: int, status: int = 200):
    headers = {"content-encoding": coding} if coding else {}

    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, stream=Raw(body, chunk), headers=headers)

    return answer


def client_for(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def peak_of(call) -> tuple[int, BaseException | None]:
    tracemalloc.start()
    caught: BaseException | None = None
    try:
        await call()
    except ProviderError as exc:
        caught = exc
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return peak, caught


@pytest.mark.parametrize("chunk", [len(GZIP_BOMB), 64 * KIB, 1 * KIB])
async def test_a_gzip_bomb_is_refused_without_expanding_it(chunk):
    assert len(GZIP_BOMB) < 2 * MIB
    async with client_for(answer_with(GZIP_BOMB, "gzip", chunk)) as client:
        peak, exc = await peak_of(lambda: vendor_http.get(client, URL, {}, max_bytes=LIMIT))
    assert isinstance(exc, ProviderError) and exc.oversized and exc.response_limit == LIMIT
    assert "BROKER_VENDOR_MAX_RESPONSE_BYTES" in exc.message
    # Before the fix one 1.1 MiB chunk expanded whole: a peak of about 2.4 GiB.
    assert peak < 4 * LIMIT, f"peak {peak / MIB:.1f} MiB"


@pytest.mark.parametrize(("coding", "wbits"), [("deflate", 15), ("deflate", -15), ("x-gzip", 31)])
async def test_deflate_and_x_gzip_bombs_are_refused_without_expanding_them(coding, wbits):
    packed = bomb(1100, wbits)
    async with client_for(answer_with(packed, coding, len(packed))) as client:
        peak, exc = await peak_of(lambda: vendor_http.get(client, URL, {}, max_bytes=LIMIT))
    assert isinstance(exc, ProviderError) and exc.oversized
    assert peak < 4 * LIMIT, f"peak {peak / MIB:.1f} MiB"


async def test_a_compressed_create_bomb_keeps_the_vendor_id_from_its_decoded_start():
    async with client_for(answer_with(GZIP_BOMB, "gzip", len(GZIP_BOMB))) as client:
        peak, exc = await peak_of(lambda: vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT))
    assert isinstance(exc, ProviderError)
    assert exc.outcome_unknown and exc.oversized and exc.vendor_id == "resp_bomb"
    assert peak < 4 * LIMIT, f"peak {peak / MIB:.1f} MiB"


async def test_a_compressed_error_answer_is_read_within_its_own_small_limit():
    async with client_for(answer_with(GZIP_BOMB, "gzip", 16 * KIB, status=500)) as client:
        peak, exc = await peak_of(lambda: vendor_http.get(client, URL, {}, max_bytes=LIMIT))
    assert isinstance(exc, ProviderError) and exc.message == "fetch failed, HTTP 500"
    assert peak < 4 * vendor_http.ERROR_BODY_BYTES + 64 * KIB, f"peak {peak / KIB:.0f} KiB"


def encodings(raw: bytes) -> list[tuple[str | None, bytes]]:
    zlib_wrapped = zlib.compress(raw)
    raw_deflate = zlib.compressobj(6, zlib.DEFLATED, -15)
    return [
        (None, raw),
        ("identity", raw),
        ("gzip", gzip.compress(raw)),
        ("x-gzip", gzip.compress(raw)),
        ("GZIP", gzip.compress(raw)),
        ("deflate", zlib_wrapped),
        ("deflate", raw_deflate.compress(raw) + raw_deflate.flush()),
    ]


@pytest.mark.parametrize("chunk", [7, 4 * KIB, 1 * MIB])
async def test_answers_within_the_limit_decode_in_any_chunking(chunk):
    data = {"id": "resp_1", "status": "completed", "text": "z" * (300 * KIB)}
    raw = json.dumps(data).encode()
    for coding, body in encodings(raw):
        async with client_for(answer_with(body, coding, chunk)) as client:
            assert await vendor_http.get(client, URL, {}, max_bytes=LIMIT) == data, coding


async def test_exactly_the_limit_is_accepted_and_one_byte_more_is_not():
    def body(size: int) -> bytes:
        head = b'{"id": "resp_1", "pad": "'
        return head + b"p" * (size - len(head) - 2) + b'"}'

    for coding, packed in encodings(body(LIMIT)):
        async with client_for(answer_with(packed, coding, 64 * KIB)) as client:
            assert (await vendor_http.get(client, URL, {}, max_bytes=LIMIT))["id"] == "resp_1"
    for coding, packed in encodings(body(LIMIT + 1)):
        async with client_for(answer_with(packed, coding, 64 * KIB)) as client:
            with pytest.raises(ProviderError) as caught:
                await vendor_http.get(client, URL, {}, max_bytes=LIMIT)
        assert caught.value.oversized, coding


async def test_the_broker_asks_for_gzip_or_deflate_only():
    seen: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.extend(request.headers.get_list("accept-encoding"))
        return httpx.Response(200, json={"id": "resp_1"})

    asks_for_brotli = {"accept-encoding": "br, zstd", "Authorization": "Bearer x"}
    async with client_for(answer) as client:
        await vendor_http.get(client, URL, asks_for_brotli)
        await vendor_http.post(client, URL, asks_for_brotli, "cancel")
        await vendor_http.create(client, URL, {}, asks_for_brotli)
    assert seen == ["gzip, deflate"] * 3


@pytest.mark.parametrize("coding", ["br", "zstd", "compress", "gzip, gzip", "gzip, br"])
async def test_other_content_codings_are_refused(coding):
    body = json.dumps({"id": "resp_1"}).encode()
    async with client_for(answer_with(body, coding, 1024)) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, URL, {}, max_bytes=LIMIT)
        exc = caught.value
        assert not exc.oversized and not exc.outcome_unknown
        assert "content coding" in exc.message and "gzip, deflate" in exc.message
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
        assert caught.value.outcome_unknown and "outcome unknown" in caught.value.message
    error = answer_with(json.dumps({"error": {"message": "m"}}).encode(), coding, 1024, 500)
    async with client_for(error) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, URL, {}, max_bytes=LIMIT)
    assert caught.value.message == "fetch failed, HTTP 500"


async def test_a_corrupt_compressed_answer_is_a_provider_error():
    corrupt = b"this is not gzip data" * 8
    async with client_for(answer_with(corrupt, "gzip", 1024)) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, URL, {}, max_bytes=LIMIT)
        assert "corrupt" in caught.value.message and not caught.value.outcome_unknown
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
        assert caught.value.outcome_unknown
