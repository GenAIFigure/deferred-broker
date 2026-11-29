"""A create series whose every attempt waits for a pool slot ends before the create limit.

Such a series never sent anything, so it must end as ``not_sent`` (key released, no
consent needed), not be cut off by CREATE_CALL_LIMIT_SECONDS as an unknown outcome.
"""

from __future__ import annotations

import asyncio

import httpx
import pytest

from deferred_broker import api
from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError


def worst_unsent_series_seconds() -> float:
    timeout = vendor_http.DEFAULT_TIMEOUT
    assert timeout.pool is not None and timeout.connect is not None
    # An attempt may wait the full pool timeout, then the TCP connect and the TLS
    # handshake, each up to the connect timeout, and still never write the request.
    attempt = timeout.pool + 2 * timeout.connect
    backoff = sum(
        vendor_http.CREATE_BACKOFF_SECONDS * n for n in range(1, vendor_http.CREATE_ATTEMPTS)
    )
    return vendor_http.CREATE_ATTEMPTS * attempt + backoff


def test_the_worst_unsent_series_ends_before_the_create_limit():
    worst = worst_unsent_series_seconds()
    assert worst < api.CREATE_CALL_LIMIT_SECONDS, (
        f"{worst:.0f} s of pool and connect waits, limit {api.CREATE_CALL_LIMIT_SECONDS:.0f} s"
    )


SCALE = 0.01


class PoolExhausted(httpx.AsyncBaseTransport):
    """Waits the client's pool timeout, then gives up as httpcore does."""

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(vendor_http.DEFAULT_TIMEOUT.pool * SCALE)
        raise httpx.PoolTimeout("no connection available")


async def test_a_scaled_series_of_pool_waits_ends_as_not_sent(monkeypatch):
    monkeypatch.setattr(
        vendor_http, "CREATE_BACKOFF_SECONDS", vendor_http.CREATE_BACKOFF_SECONDS * SCALE
    )
    monkeypatch.setattr(api, "CREATE_CALL_LIMIT_SECONDS", api.CREATE_CALL_LIMIT_SECONDS * SCALE)
    async with httpx.AsyncClient(transport=PoolExhausted()) as client:
        with vendor_http.watch_create() as watch, pytest.raises(ProviderError) as caught:
            await api._vendor_create(
                vendor_http.create(client, "https://v.example/r", {}, {}), watch
            )
    exc = caught.value
    assert exc.not_sent and not exc.outcome_unknown, exc.message
    assert api._create_outcome(exc) == "not_sent"
