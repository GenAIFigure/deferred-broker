"""A compressed vendor answer is accepted only when its compressed stream is complete.

The broker decodes gzip and deflate itself. Besides the decoded-byte limit, the raw
bytes read from the network have a budget of their own, so input that never decodes to
anything (data after the end of the stream, empty gzip members, empty deflate blocks)
cannot hold memory or keep the read going. A body that stops before its stream end, or
carries bytes after it that are not a further gzip member, is a malformed answer.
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
LIMIT = 256 * KIB
URL = "https://vendor.example/r"
ANSWER = {"id": "resp_1", "status": "completed", "text": "z" * (8 * KIB)}
RAW = json.dumps(ANSWER).encode()
# gzip members one answer may have; the two vendors send one.
MEMBER_CAP = 16


class Raw(httpx.AsyncByteStream):
    """Raw (still encoded) body bytes in chunks of ``chunk`` bytes."""

    def __init__(self, data: bytes, chunk: int) -> None:
        self.data = data
        self.chunk = chunk

    async def __aiter__(self):
        for start in range(0, len(self.data), self.chunk):
            yield self.data[start : start + self.chunk]


def client_for(body: bytes, coding: str, chunk: int = 64 * KIB) -> httpx.AsyncClient:
    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Raw(body, chunk), headers={"content-encoding": coding})

    return httpx.AsyncClient(transport=httpx.MockTransport(answer))


async def fetch(body: bytes, coding: str, chunk: int = 64 * KIB, limit: int = LIMIT):
    async with client_for(body, coding, chunk) as client:
        return await vendor_http.get(client, URL, {}, max_bytes=limit)


async def refused(body: bytes, coding: str, chunk: int = 64 * KIB) -> ProviderError:
    with pytest.raises(ProviderError) as caught:
        await fetch(body, coding, chunk)
    return caught.value


async def peak_of(call) -> tuple[int, object]:
    tracemalloc.start()
    try:
        result: object = await call()
    except ProviderError as exc:
        result = exc
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return peak, result


def zlib_deflate(data: bytes) -> bytes:
    return zlib.compress(data)


def raw_deflate(data: bytes) -> bytes:
    packer = zlib.compressobj(6, zlib.DEFLATED, -15)
    return packer.compress(data) + packer.flush()


CODINGS = [("gzip", gzip.compress), ("deflate", zlib_deflate), ("deflate", raw_deflate)]


# Input that decodes to nothing


def empty_blocks_after_the_answer(raw_size: int) -> bytes:
    """One gzip member: the answer, then empty stored blocks, which decode to nothing."""
    packer = zlib.compressobj(6, zlib.DEFLATED, 31)
    start = packer.compress(RAW) + packer.flush(zlib.Z_SYNC_FLUSH)
    empty_stored_block = b"\x00\x00\x00\xff\xff"  # not final, byte aligned, LEN 0
    return start + empty_stored_block * (raw_size // 5) + packer.flush()


async def test_empty_gzip_members_after_the_answer_are_refused_with_bounded_memory():
    # Each empty member is 20 valid bytes that decode to nothing: the decoded count never
    # moves. The member cap refuses them long before the raw budget would.
    empties = gzip.compress(b"") * (4 * MIB // 20)
    body = gzip.compress(RAW) + empties
    peak, result = await peak_of(lambda: fetch(body, "gzip"))
    held = f"peak {peak / KIB:.0f} KiB"
    assert isinstance(result, ProviderError), f"accepted 4 MiB of empty members, {held}"
    assert "gzip members" in result.message and not result.oversized
    assert peak < 4 * LIMIT, f"peak {peak / KIB:.0f} KiB"


async def test_empty_deflate_blocks_past_the_raw_budget_are_refused_as_oversized():
    # Within one member, input that decodes to nothing is stopped by the raw budget.
    body = empty_blocks_after_the_answer(2 * MIB)
    peak, result = await peak_of(lambda: fetch(body, "gzip"))
    assert isinstance(result, ProviderError), "accepted 2 MiB of empty blocks"
    assert result.oversized and result.response_limit == LIMIT
    assert "BROKER_VENDOR_MAX_RESPONSE_BYTES" in result.message
    assert peak < 4 * LIMIT, f"peak {peak / KIB:.0f} KiB"


async def test_data_after_the_gzip_end_is_refused_with_bounded_memory():
    body = gzip.compress(RAW) + b"\x00" * (4 * MIB)
    peak, result = await peak_of(lambda: fetch(body, "gzip"))
    held = f"peak {peak / KIB:.0f} KiB"
    assert isinstance(result, ProviderError), f"accepted 4 MiB of trailing input, {held}"
    assert not result.oversized
    assert peak < 4 * LIMIT, f"peak {peak / KIB:.0f} KiB"


async def test_a_create_refused_for_its_raw_size_keeps_the_vendor_id():
    body = empty_blocks_after_the_answer(2 * MIB)
    async with client_for(body, "gzip") as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
    exc = caught.value
    assert exc.outcome_unknown and exc.oversized and exc.vendor_id == "resp_1"


async def test_empty_deflate_blocks_are_not_kept_one_per_chunk():
    # A stream that flushes an empty stored block every few bytes decodes to the answer;
    # read in 8-byte chunks, each step yields no output and must not be kept.
    packer = zlib.compressobj(6, zlib.DEFLATED, 31)
    start = packer.compress(RAW) + packer.flush(zlib.Z_SYNC_FLUSH)
    empty_stored_block = b"\x00\x00\x00\xff\xff"  # not final, byte aligned, LEN 0
    body = start + empty_stored_block * (52 * KIB) + packer.flush()
    peak, result = await peak_of(lambda: fetch(body, "gzip", chunk=8))
    assert result == ANSWER
    # One empty entry per chunk was about 33000 list slots (about 290 KiB of pointers).
    assert peak < 160 * KIB, f"peak {peak / KIB:.0f} KiB"


# End of stream


@pytest.mark.parametrize("cut", [1, 4, 8, 9])
async def test_a_gzip_answer_without_its_full_trailer_is_refused(cut):
    # The trailer is CRC32 and ISIZE, 8 bytes; cut 9 also takes the last deflate byte.
    body = gzip.compress(RAW)[:-cut]
    exc = await refused(body, "gzip")
    assert not exc.oversized and not exc.outcome_unknown
    assert "compressed" in exc.message
    async with client_for(body, "gzip") as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
    # The decoded start names the turn, so the id is kept (as for an oversized create).
    assert caught.value.outcome_unknown and caught.value.vendor_id == "resp_1"


async def test_a_deflate_answer_without_its_end_is_refused():
    zlib_body = zlib_deflate(RAW)
    exc = await refused(zlib_body[:-4], "deflate")  # no Adler-32
    assert not exc.oversized
    packer = zlib.compressobj(6, zlib.DEFLATED, -15)
    no_final_block = packer.compress(RAW) + packer.flush(zlib.Z_SYNC_FLUSH)
    exc = await refused(no_final_block, "deflate")
    assert not exc.oversized


@pytest.mark.parametrize("offset", [-8, -1])
async def test_a_gzip_trailer_that_does_not_match_is_refused(offset):
    # offset -8 changes the CRC32, -1 the ISIZE.
    body = bytearray(gzip.compress(RAW))
    body[offset] ^= 0x01
    exc = await refused(bytes(body), "gzip")
    assert "corrupt" in exc.message and not exc.oversized


# Data after the stream end


@pytest.mark.parametrize("chunk", [5, 64 * KIB])
async def test_a_second_gzip_member_is_decoded_as_part_of_the_answer(chunk):
    cut = len(RAW) // 2
    body = gzip.compress(RAW[:cut]) + gzip.compress(RAW[cut:])
    assert await fetch(body, "gzip", chunk) == ANSWER


@pytest.mark.parametrize("garbage", [b"\n", b"\x00\x00", b"garbage after the member", b"\x1f"])
async def test_bytes_after_a_gzip_member_that_are_not_a_member_are_refused(garbage):
    exc = await refused(gzip.compress(RAW) + garbage, "gzip")
    assert not exc.oversized and "compressed" in exc.message


@pytest.mark.parametrize("encode", [zlib_deflate, raw_deflate])
@pytest.mark.parametrize("trailing", [b"\n", zlib.compress(b"{}")])
async def test_bytes_after_a_deflate_stream_are_refused(encode, trailing):
    exc = await refused(encode(RAW) + trailing, "deflate")
    assert not exc.oversized and "compressed" in exc.message


# Legitimate answers stay accepted


@pytest.mark.parametrize(("coding", "encode"), CODINGS)
@pytest.mark.parametrize("chunk", [1, 3, 64 * KIB])
async def test_complete_answers_decode_in_any_chunking(coding, encode, chunk):
    small = json.dumps({"id": "resp_1", "status": "completed"}).encode()
    assert await fetch(encode(small), coding, chunk) == {"id": "resp_1", "status": "completed"}


async def test_an_incompressible_answer_at_exactly_the_limit_fits_the_raw_budget():
    # Stored blocks (level 0) are the largest form a compressor emits for incompressible
    # data: the decoded size plus 5 bytes per block and the framing.
    head = b'{"id": "resp_1", "pad": "'
    body = head + b"p" * (LIMIT - len(head) - 2) + b'"}'
    assert len(body) == LIMIT
    stored = zlib.compressobj(0, zlib.DEFLATED, 31)
    packed = stored.compress(body) + stored.flush()
    assert len(packed) > LIMIT
    assert (await fetch(packed, "gzip"))["id"] == "resp_1"
    # The same answer flushed every 64 bytes, as a streaming server might send it.
    flushing = zlib.compressobj(6, zlib.DEFLATED, 31)
    parts = [
        flushing.compress(body[i : i + 64]) + flushing.flush(zlib.Z_SYNC_FLUSH)
        for i in range(0, len(body), 64)
    ]
    packed = b"".join(parts) + flushing.flush()
    assert (await fetch(packed, "gzip"))["id"] == "resp_1"


async def test_an_empty_compressed_body_reads_as_empty():
    exc = await refused(b"", "gzip")
    assert "not JSON" in exc.message


# Work per answer and the vendor id of a create answer that cannot be read


def split_members(data: bytes, count: int) -> bytes:
    step = -(-len(data) // count)
    return b"".join(gzip.compress(data[i : i + step]) for i in range(0, len(data), step))


async def test_empty_gzip_members_filling_the_raw_budget_start_few_decoders(monkeypatch):
    # At the default limit about 950,000 empty members fit in the raw budget; one zlib
    # decoder each kept the event loop busy for over a second per answer.
    limit = vendor_http.DEFAULT_MAX_RESPONSE_BYTES
    body = gzip.compress(RAW)
    body += gzip.compress(b"") * ((vendor_http.raw_budget(limit) - len(body)) // 20)
    made = 0
    real = zlib.decompressobj

    def counting(*args, **kwargs):
        nonlocal made
        made += 1
        return real(*args, **kwargs)

    monkeypatch.setattr(zlib, "decompressobj", counting)
    with pytest.raises(ProviderError) as caught:
        await fetch(body, "gzip", limit=limit)
    assert made <= MEMBER_CAP + 1, f"{made} decoders"
    assert "gzip members" in caught.value.message and not caught.value.oversized


async def test_gzip_members_up_to_the_cap_are_one_answer_and_one_more_is_refused():
    cap = MEMBER_CAP
    assert await fetch(split_members(RAW, cap), "gzip", chunk=7) == ANSWER
    body = split_members(RAW, cap + 1)
    exc = await refused(body, "gzip")
    assert "gzip members" in exc.message and not exc.oversized and not exc.outcome_unknown


SMALL = json.dumps({"id": "resp_abc123", "status": "queued"}).encode()


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        pytest.param(gzip.compress(SMALL)[:-8], "resp_abc123", id="no trailer"),
        pytest.param(gzip.compress(SMALL)[:-3], "resp_abc123", id="part of the trailer"),
        pytest.param(gzip.compress(SMALL) + b"\x00" * 4, "resp_abc123", id="trailing zeros"),
        pytest.param(gzip.compress(SMALL) + b"junk", "resp_abc123", id="trailing bytes"),
        pytest.param(split_members(RAW, MEMBER_CAP + 1), "resp_1", id="too many members"),
    ],
)
async def test_an_unreadable_create_answer_keeps_the_vendor_id_from_its_decoded_start(
    body, expected
):
    async with client_for(body, "gzip") as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
    exc = caught.value
    # As for an oversized create: the id is kept, the outcome is unknown, the body unused.
    assert exc.vendor_id == expected and exc.outcome_unknown and not exc.oversized
    assert f"vendor id {expected}" in exc.message and "accepted the turn" in exc.message
    # A fetch answer stays a plain malformed-body error.
    async with client_for(body, "gzip") as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, URL, {}, max_bytes=LIMIT)
    assert caught.value.vendor_id is None and not caught.value.outcome_unknown


def flipped(body: bytes, offset: int) -> bytes:
    changed = bytearray(body)
    changed[offset] ^= 0x01
    return bytes(changed)


@pytest.mark.parametrize("offset", [-8, -1, 12])
async def test_a_create_answer_zlib_finds_corrupt_gives_no_vendor_id(offset):
    # -8 the CRC32, -1 the ISIZE, 12 a deflate byte: the decoded bytes are known wrong.
    for chunk in (1 * KIB, 7):
        async with client_for(flipped(gzip.compress(SMALL), offset), "gzip", chunk) as client:
            with pytest.raises(ProviderError) as caught:
                await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
        assert caught.value.vendor_id is None and caught.value.outcome_unknown


async def test_an_unreadable_create_answer_cut_inside_the_id_has_no_vendor_id():
    body = gzip.compress(b'{"id": "resp_abc123", "status": "queued"}')
    packer = zlib.compressobj(6, zlib.DEFLATED, 31)
    cut = packer.compress(b'{"id": "resp_ab') + packer.flush(zlib.Z_SYNC_FLUSH)
    for broken in (cut, b"not gzip at all " * 4):
        async with client_for(broken, "gzip") as client:
            with pytest.raises(ProviderError) as caught:
                await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
        assert caught.value.vendor_id is None and caught.value.outcome_unknown
        assert "outcome unknown" in caught.value.message
    async with client_for(body, "gzip") as client:  # the complete answer is accepted
        assert (await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT))["id"]


# The outcome does not depend on how the body is split into reads


class Parts(httpx.AsyncByteStream):
    def __init__(self, parts: list[bytes]) -> None:
        self.parts = parts

    async def __aiter__(self):
        for part in self.parts:
            yield part


async def create_outcome(parts: list[bytes]) -> tuple[bool, str | None]:
    """(refused, vendor id kept) for a create answer read as ``parts``."""

    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Parts(parts), headers={"content-encoding": "gzip"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
        try:
            await vendor_http.create(client, URL, {}, {}, max_bytes=LIMIT)
        except ProviderError as exc:
            return True, exc.vendor_id
    return False, None


def splits(body: bytes) -> list[list[bytes]]:
    """Every split into two reads, one-byte reads, and the whole body in one read."""
    ways = [[body[:k], body[k:]] for k in range(1, len(body))]
    return [*ways, [body[i : i + 1] for i in range(len(body))], [body]]


FIRST = gzip.compress(SMALL)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        pytest.param(FIRST + b"junk", (True, "resp_abc123"), id="trailing bytes"),
        pytest.param(FIRST + b"\x1f", (True, "resp_abc123"), id="one trailing byte"),
        pytest.param(FIRST + b"\x00" * 3, (True, "resp_abc123"), id="trailing zeros"),
        pytest.param(
            FIRST + flipped(gzip.compress(b'{"more": 1}'), -8),
            (True, "resp_abc123"),
            id="second member bad crc",
        ),
        pytest.param(
            FIRST + flipped(gzip.compress(b'{"more": 1}'), 12),
            (True, "resp_abc123"),
            id="second member bad block",
        ),
        pytest.param(
            FIRST + gzip.compress(b'{"more": 1}')[:-4],
            (True, "resp_abc123"),
            id="second member cut short",
        ),
        pytest.param(flipped(FIRST, -8) + b"junk", (True, None), id="first member bad crc"),
        pytest.param(FIRST[:-8], (True, "resp_abc123"), id="first member without trailer"),
        pytest.param(
            split_members(SMALL, 2) + b"junk", (True, "resp_abc123"), id="two members then junk"
        ),
    ],
)
async def test_a_create_answer_has_the_same_outcome_in_every_split(body, expected):
    outcomes = {}
    for parts in splits(body):
        outcomes.setdefault(await create_outcome(parts), []).append([len(p) for p in parts])
    assert set(outcomes) == {expected}, {k: v[:3] for k, v in outcomes.items()}


async def test_a_valid_two_member_answer_is_accepted_in_every_split():
    body = split_members(SMALL, 2)
    for parts in splits(body):
        assert await create_outcome(parts) == (False, None), [len(p) for p in parts]
