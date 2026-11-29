"""A vendor answer for the turn's vendor id ends a run of 404 answers.

The poller fails a turn after BROKER_POLL_MAX_NOT_FOUND vendor 404 answers in a row: the
vendor no longer has it. An HTTP 200 over BROKER_VENDOR_MAX_RESPONSE_BYTES cannot be
read, but it shows that the vendor still has the turn, so the 404 answers before it and
after it are not in a row. The same holds for a cancel the vendor accepted. Without the
reset, 404, oversized 200, 404 failed a live turn and stopped polling it for good.
"""

from __future__ import annotations

import json

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.poller import OVERSIZE_STOP_AFTER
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


class Vendor:
    """An OpenAI endpoint: a create answers queued, each fetch takes the next answer and a
    cancel is accepted while the response keeps running."""

    def __init__(self, fetches: list[httpx.Response]) -> None:
        self.fetches = fetches
        self.fetch_calls = 0
        self.cancel_calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return httpx.Response(200, json=CREATED)
        if request.method == "POST" and request.url.path.endswith("/cancel"):
            self.cancel_calls += 1
            return running_answer()
        self.fetch_calls += 1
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


def two_404s(make_settings):
    return make_settings(
        BROKER_FAKE_ENABLED="false",
        BROKER_VENDOR_MAX_RESPONSE_BYTES=str(SMALL),
        BROKER_POLL_MAX_NOT_FOUND="2",
    )


async def poll_now(app, job_id: str) -> int:
    store: Store = app.state.store
    turn = store.latest_turn(job_id)
    store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


async def test_an_oversized_answer_between_two_404s_keeps_the_turn(make_settings, clock):
    vendor = Vendor([gone(), big(), gone()])
    async with running(two_404s(make_settings), providers=providers(vendor), clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).not_found_streak == 1
        assert await poll_now(app, job_id) == 1
        assert await poll_now(app, job_id) == 1

        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.not_found_streak == 1
        assert turn.next_poll_at is not None
        assert store.get_job(job_id).state is JobState.QUEUED
    assert vendor.fetch_calls == 3


async def test_the_oversized_answer_that_stops_polling_ends_the_404_streak(make_settings, clock):
    """A 404, then OVERSIZE_STOP_AFTER oversized answers in a row stop automatic polling;
    an inbound event still asks for one fetch. A 404 to that fetch is the first in a row:
    the oversized answers ended the run before them."""
    oversized = [big() for _ in range(OVERSIZE_STOP_AFTER)]
    vendor = Vendor([gone(), *oversized, gone()])
    async with running(two_404s(make_settings), providers=providers(vendor), clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).not_found_streak == 1
        for _ in range(OVERSIZE_STOP_AFTER):
            assert await poll_now(app, job_id) == 1
        stopped = store.latest_turn(job_id)
        assert stopped.next_poll_at is None and "polling stopped" in stopped.error

        assert app.state.poller.request_poll(stopped)
        assert await app.state.poller.run_once() == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.not_found_streak == 1
        assert store.get_job(job_id).state is JobState.QUEUED
    assert vendor.fetch_calls == OVERSIZE_STOP_AFTER + 2


async def test_an_accepted_cancel_ends_the_404_streak(make_settings, clock):
    """The vendor accepted a cancel for the vendor id between two 404 answers: it had the
    turn then, so the second 404 is the first in a row and the turn stays cancelling."""
    vendor = Vendor([gone(), gone()])
    async with running(two_404s(make_settings), providers=providers(vendor), clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).not_found_streak == 1
        cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancel.status_code == 200 and cancel.json()["state"] == "cancelling"
        assert await poll_now(app, job_id) == 1

        turn = store.latest_turn(job_id)
        assert turn.state is JobState.CANCELLING, turn.error
        assert turn.not_found_streak == 1
        assert turn.next_poll_at is not None
    assert vendor.cancel_calls == 1


async def test_an_answer_dropped_while_the_job_is_locked_ends_the_404_streak(make_settings, clock):
    """A fetch that finishes while another request holds the job's lock is dropped and
    polled again soon. Its HTTP 200 still showed that the vendor has the turn."""
    vendor = Vendor([gone(), running_answer(), gone()])
    async with running(two_404s(make_settings), providers=providers(vendor), clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        assert await poll_now(app, job_id) == 1
        async with app.state.poller.locks.hold(job_id):
            assert await poll_now(app, job_id) == 1
        assert await poll_now(app, job_id) == 1

        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.not_found_streak == 1
    assert vendor.fetch_calls == 3


async def test_two_404s_in_a_row_still_fail_the_turn(make_settings, clock):
    vendor = Vendor([big(), gone(), gone()])
    async with running(two_404s(make_settings), providers=providers(vendor), clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(3):
            assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.FAILED and turn.next_poll_at is None
        assert "404 for this turn 2 times in a row" in turn.error
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "failed"
