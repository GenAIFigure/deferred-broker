"""The vendor id of an oversized create answer is read structurally from the kept prefix.

Only a complete string member ``id`` of the top-level object counts, wherever it sits
among the members before the prefix ends. Nested objects, arrays and strings (escapes
included) are skipped, so an ``id`` key inside them is never taken.
"""

from __future__ import annotations

import json

import httpx
import pytest

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError

KIB = 1024
MIB = 1024 * KIB
LIMIT = 1 * MIB


class Endless(httpx.AsyncByteStream):
    """A create answer that starts with ``prefix`` and runs past the limit."""

    def __init__(self, prefix: bytes, total: int = 4 * MIB, chunk: int = 16 * KIB) -> None:
        self.prefix = prefix
        self.total = total
        self.chunk = chunk

    async def __aiter__(self):
        yield self.prefix
        sent = len(self.prefix)
        while sent < self.total:
            part = b"x" * min(self.chunk, self.total - sent)
            sent += len(part)
            yield part


async def oversized_create(prefix: bytes) -> ProviderError:
    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Endless(prefix))

    async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, "https://vendor.example/c", {}, {}, max_bytes=LIMIT)
    exc = caught.value
    assert exc.outcome_unknown and exc.oversized
    return exc


def nested_object(kib: int) -> dict:
    """A nested value of about ``kib`` KiB with id keys, braces and quotes inside strings."""
    items = [
        {"id": f"inner_{n}", "text": 'a "quoted" } ] { [ "id": "fake" \\', "deep": {"id": "x"}}
        for n in range(kib * 1024 // 90)
    ]
    return {"id": "meta_id", "items": items, "list": [[{"id": "y"}], "]", "}"]}


async def test_an_id_that_is_the_first_member_is_kept():
    exc = await oversized_create(b'{"id": "resp_first", "status": "queued", "pad": "')
    assert exc.vendor_id == "resp_first"
    assert "resp_first" in exc.message


async def test_an_id_after_the_status_member_is_kept():
    exc = await oversized_create(b'{"status": "queued", "id": "resp_after", "pad": "')
    assert exc.vendor_id == "resp_after"


async def test_an_id_after_a_large_nested_object_within_the_bound_is_kept():
    meta = json.dumps(nested_object(40)).encode()
    assert 30 * KIB < len(meta) < vendor_http.HEAD_BYTES - 100
    prefix = b'{"object": "response", "metadata": ' + meta + b', "id": "resp_late", "pad": "'
    exc = await oversized_create(prefix)
    assert exc.vendor_id == "resp_late"


async def test_an_id_key_inside_a_nested_value_is_not_taken():
    meta = json.dumps(nested_object(2)).encode()
    exc = await oversized_create(b'{"status": "queued", "metadata": ' + meta + b', "pad": "')
    assert exc.vendor_id is None
    assert "outcome unknown" in exc.message


async def test_escaped_quotes_in_strings_do_not_end_them():
    prefix = (
        b'{"note": "he wrote \\"id\\": \\"resp_fake\\" and a backslash \\\\", '
        b'"other\\"key": "v", "id": "resp_real", "pad": "'
    )
    exc = await oversized_create(prefix)
    assert exc.vendor_id == "resp_real"


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [
        (b'{"id": "resp_a"', "resp_a"),
        (b' \n\t{ "id" : "resp_ws" ,', "resp_ws"),
        (b'{"\\u0069d": "resp_escaped_key", "x": 1', "resp_escaped_key"),
        (b'{"n": -1.5e3, "t": true, "f": false, "z": null, "a": [], "o": {}, "id": "r1"', "r1"),
        # The value is cut off inside the id string: never a partial id.
        (b'{"status": "queued", "id": "resp_cut', None),
        (b'{"status": "queued", "id": "resp_cut"', "resp_cut"),
        # Not a string, or outside the allowed id characters.
        (b'{"id": 12345, "status": "queued"', None),
        (b'{"id": "resp\\"quote", "status": "queued"', None),
        (b'{"id": "../../admin", "status": "queued"', None),
        (b'{"id": "", "status": "queued"', None),
        (b'{"id": "' + b"a" * 257 + b'"', None),
        # The top level is not an object, or the prefix is not JSON.
        (b'[{"id": "resp_in_array"}]', None),
        (b'"id": "resp_no_object"', None),
        (b'{"status" "queued", "id": "resp_bad"', None),
        (b'{"a": [1, 2}, "id": "resp_mismatch"', None),
        (b"", None),
        # A nested id only, then the prefix ends before any top-level id.
        (b'{"meta": {"id": "inner"}, "list": [{"id": "inner2"}], "pad": "', None),
        # A string value holding what looks like a member.
        (b'{"text": "\\", \\"id\\": \\"resp_fake", "id": "resp_ok"', "resp_ok"),
    ],
)
def test_top_level_id_scan(prefix, expected):
    assert vendor_http.top_level_id(prefix) == expected


def test_an_id_past_the_bound_is_not_read():
    pad = b'{"pad": "' + b"x" * vendor_http.HEAD_BYTES + b'", "id": "resp_far"}'
    assert vendor_http.top_level_id(pad) is None


def test_deep_nesting_in_the_prefix_is_skipped_without_recursion():
    deep = b"[" * 50_000 + b"]" * 50_000
    assert vendor_http.top_level_id(b'{"a": ' + deep[: vendor_http.HEAD_BYTES]) is None
    small = b'{"a": ' + b"[" * 5_000 + b"]" * 5_000 + b', "id": "resp_deep"'
    assert vendor_http.top_level_id(small) == "resp_deep"
