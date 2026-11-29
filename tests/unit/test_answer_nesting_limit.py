"""A 2xx vendor answer nested deeper than the broker's limit is not JSON to the broker.

The limit is checked before parsing, so the outcome is the same on every Python version:
some versions' parsers refuse deep nesting with RecursionError, others parse it.
"""

from __future__ import annotations

import json

import httpx
import pytest

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError

URL = "https://vendor.example/r"
DEPTH = 128  # the documented limit for 2xx answers


def nested(levels: int) -> bytes:
    """An answer object whose deepest array is at ``levels`` levels, the object counted."""
    inner = b"[" * (levels - 1) + b"]" * (levels - 1)
    return b'{"id": "resp_deep", "status": "queued", "v": ' + inner + b"}"


def client_for(body: bytes) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, content=body))
    )


@pytest.mark.parametrize("levels", [DEPTH + 1, 1_000, 100_000])
async def test_an_answer_past_the_limit_is_handled_as_not_json(levels):
    body = nested(levels)
    async with client_for(body) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, URL, {})
        assert caught.value.message == "fetch failed, response is not JSON"
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {})
    # As for any create answer that is not JSON: the id at its start is kept.
    assert caught.value.vendor_id == "resp_deep" and caught.value.outcome_unknown


async def test_an_answer_at_the_limit_is_parsed():
    async with client_for(nested(DEPTH)) as client:
        assert (await vendor_http.get(client, URL, {}))["id"] == "resp_deep"


async def test_brackets_inside_strings_do_not_count():
    text = '[{"\\"' * 400 + "\\\\" + '"]' * 10
    body = json.dumps({"id": "resp_text", "output": [{"text": text}], "v": [[[]]]}).encode()
    async with client_for(body) as client:
        data = await vendor_http.get(client, URL, {})
    assert data["output"][0]["text"] == text
