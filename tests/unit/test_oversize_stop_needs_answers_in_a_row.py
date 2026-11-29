"""Polling stops after OVERSIZE_STOP_AFTER oversized answers in a row, not in total.

An answer over BROKER_VENDOR_MAX_RESPONSE_BYTES does not fail the turn; after five in a
row the turn is no longer scheduled. Any other outcome between them (a readable status,
a 404, a failed fetch, an unreadable body) ends the run: the count and its note go, and
the next oversized answer is the first again. Before, only a readable status reset it,
so oversized answers with errors between them stopped polling.
"""

from __future__ import annotations

import json

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.poller import OVERSIZE_STOP_AFTER
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.store import Store

KIB = 1024
OPENAI_BASE = "https://openai.test/v1"
LIMIT_NAME = "BROKER_VENDOR_MAX_RESPONSE_BYTES"
SMALL = 64 * KIB
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")


def big() -> httpx.Response:
    data = {**CREATED, "status": "in_progress", "pad": "x" * (200 * KIB)}
    return httpx.Response(200, content=json.dumps(data).encode())


def gone() -> httpx.Response:
    return httpx.Response(404, json={"error": {"message": "No response found"}})


def broken() -> httpx.Response:
    return httpx.Response(500, json={"error": {"message": "internal error"}})


def malformed() -> httpx.Response:
    return httpx.Response(200, content=b"<html>upstream page</html>")


class Vendor:
    def __init__(self, fetches: list[httpx.Response]) -> None:
        self.fetches = fetches

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json=CREATED)
        return self.fetches.pop(0)


def providers(vendor: Vendor) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(
            SecretStr("sk-test-abcdefgh"),
            base_url=OPENAI_BASE,
            client=client,
            max_response_bytes=SMALL,
        )
    }


async def poll_now(app, job_id: str) -> int:
    store: Store = app.state.store
    turn = store.latest_turn(job_id)
    store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


@pytest.mark.parametrize("between", [gone, broken, malformed], ids=["404", "500", "not-json"])
async def test_another_outcome_ends_the_oversize_run(make_settings, clock, between):
    before = [big() for _ in range(OVERSIZE_STOP_AFTER - 1)]
    after = [big() for _ in range(OVERSIZE_STOP_AFTER)]
    vendor = Vendor([*before, between(), *after])
    settings = make_settings(BROKER_FAKE_ENABLED="false", **{LIMIT_NAME: str(SMALL)})
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(OVERSIZE_STOP_AFTER - 1):
            assert await poll_now(app, job_id) == 1
        assert await poll_now(app, job_id) == 1
        cleared = store.latest_turn(job_id)
        assert cleared.error is None, cleared.error
        # The next oversized answer starts a new run; it is not the fifth in a row.
        assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.next_poll_at is not None, turn.error
        assert f"oversized fetch 1 of {OVERSIZE_STOP_AFTER}" in turn.error
        for _ in range(OVERSIZE_STOP_AFTER - 1):
            assert await poll_now(app, job_id) == 1
        stopped = store.latest_turn(job_id)
        assert stopped.next_poll_at is None
        assert f"polling stopped after {OVERSIZE_STOP_AFTER}" in stopped.error
