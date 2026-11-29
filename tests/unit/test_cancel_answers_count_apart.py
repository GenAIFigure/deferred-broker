"""A cancel that fails says nothing about the turn; a 2xx fetch answer ends a failure run.

The poller fails a turn after BROKER_POLL_MAX_FETCH_FAILURES failed fetches in a row,
or after BROKER_POLL_MAX_NOT_FOUND 404 answers in a row. A cancel is not a fetch: when
it fails (a 5xx, a timeout, a broken connection) the vendor has said nothing about the
turn, so it adds to no run and ends none. Only what a cancel answer shows about the
turn's existence counts: a 404 adds to the 404 run, a 2xx ends it. A fetch answered
with a 2xx, also one over BROKER_VENDOR_MAX_RESPONSE_BYTES, ends a run of failed
fetches. Before, two failed cancels counted as two failed fetches, and the next fetch,
an oversized 200, failed the live turn.
"""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker import api
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

KIB = 1024
OPENAI_BASE = "https://openai.test/v1"
SMALL = 64 * KIB
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")


def running_answer(pad: int = 0) -> httpx.Response:
    data = {**CREATED, "status": "in_progress"}
    if pad:
        data["pad"] = "x" * pad
    return httpx.Response(200, content=json.dumps(data).encode())


def big() -> httpx.Response:
    """In progress, 200 KiB: over the limit, so the adapter cannot read it."""
    return running_answer(200 * KIB)


def gone() -> httpx.Response:
    return httpx.Response(
        404, json={"error": {"message": "No response found", "type": "invalid_request_error"}}
    )


def broken() -> httpx.Response:
    return httpx.Response(500, json={"error": {"message": "internal error"}})


class Hangs:
    """A cancel answer that never comes: the broker's own cancel time limit ends it."""


class Vendor:
    """An OpenAI endpoint: a create answers queued; fetches and cancels take their next
    scripted answer, which may also be an exception to raise or ``Hangs``."""

    def __init__(self, fetches: list, cancels: list = ()) -> None:
        self.fetches = list(fetches)
        self.cancels = list(cancels)

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return httpx.Response(200, json=CREATED)
        queue = self.cancels if request.url.path.endswith("/cancel") else self.fetches
        answer = queue.pop(0)
        if answer is Hangs:
            await asyncio.sleep(3600)
        if isinstance(answer, Exception):
            raise answer
        return answer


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


def settings_for(make_settings, **env: str):
    return make_settings(
        BROKER_FAKE_ENABLED="false", BROKER_VENDOR_MAX_RESPONSE_BYTES=str(SMALL), **env
    )


async def poll_now(app, job_id: str) -> int:
    store: Store = app.state.store
    turn = store.latest_turn(job_id)
    store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


async def submit(client) -> str:
    response = await client.post("/jobs", json=BODY, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


FAILED_CANCELS = {
    "500": broken,
    "connection broke": lambda: httpx.ReadError("connection reset"),
    "no answer in time": lambda: Hangs,
}


@pytest.mark.parametrize("failure", list(FAILED_CANCELS))
async def test_failed_cancels_do_not_fail_a_turn_whose_next_fetch_is_oversized(
    make_settings, clock, monkeypatch, failure
):
    monkeypatch.setattr(api, "CANCEL_CALL_LIMIT_SECONDS", 0.05)
    make = FAILED_CANCELS[failure]
    vendor = Vendor([big()], cancels=[make(), make()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_FETCH_FAILURES="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        for _ in range(2):
            cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
            assert cancel.status_code == 502, cancel.text
        turn = store.latest_turn(job_id)
        assert (turn.fetch_failures, turn.not_found_streak) == (0, 0)

        assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.fetch_failures == 0
        assert turn.next_poll_at is not None


async def test_an_oversized_fetch_answer_ends_the_failure_run(make_settings, clock):
    vendor = Vendor([broken(), big(), broken()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_FETCH_FAILURES="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        for _ in range(3):
            assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.fetch_failures == 1
        assert turn.next_poll_at is not None


async def test_a_failed_cancel_between_two_404s_does_not_end_the_404_run(make_settings, clock):
    """The other direction: a cancel that failed did not show the vendor still has the
    turn, so the two fetch 404s around it are in a row."""
    vendor = Vendor([gone(), gone()], cancels=[broken()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancel.status_code == 502, cancel.text
        assert store.latest_turn(job_id).not_found_streak == 1
        assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.FAILED
        assert "404 for this turn 2 times in a row" in turn.error
