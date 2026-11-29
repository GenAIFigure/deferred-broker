"""A fetch or cancel that was never sent says nothing about the turn, so it counts nowhere.

A call that failed before its request was written (no pool slot, no connection, a proxy
that refused the tunnel) is ``not_sent``: the vendor never saw it. It adds to no failure
or 404 run and ends none, and the turn is polled again with the normal backoff. A
network outage longer than BROKER_POLL_MAX_FETCH_FAILURES fetches therefore leaves a live
turn polled. Before, every unsent fetch counted as a failed fetch, so such an outage
failed the turn, and an unsent fetch between two 404 answers ended their run.
"""

from __future__ import annotations

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

OPENAI_BASE = "https://openai.test/v1"
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")
COMPLETED = {**fixture("openai/get_completed.json"), "id": CREATED["id"]}


def gone() -> httpx.Response:
    return httpx.Response(
        404, json={"error": {"message": "No response found", "type": "invalid_request_error"}}
    )


def broken() -> httpx.Response:
    return httpx.Response(500, json={"error": {"message": "internal error"}})


def unsent() -> httpx.ConnectError:
    return httpx.ConnectError("network unreachable")


class Vendor:
    """An OpenAI endpoint: a create answers queued; fetches and cancels take their next
    scripted answer, which may also be an exception to raise."""

    def __init__(self, fetches: list, cancels: list = ()) -> None:
        self.fetches = list(fetches)
        self.cancels = list(cancels)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return httpx.Response(200, json=CREATED)
        queue = self.cancels if request.url.path.endswith("/cancel") else self.fetches
        answer = queue.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def providers(vendor: Vendor) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=OPENAI_BASE, client=client)
    }


async def poll_now(app, job_id: str) -> int:
    store: Store = app.state.store
    turn = store.latest_turn(job_id)
    store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


async def submit(client) -> str:
    response = await client.post("/jobs", json=BODY, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


async def test_an_outage_longer_than_the_failure_limit_keeps_the_turn(make_settings, clock):
    outage = 6
    vendor = Vendor([unsent() for _ in range(outage)] + [httpx.Response(200, json=COMPLETED)])
    settings = make_settings(BROKER_FAKE_ENABLED="false", BROKER_POLL_MAX_FETCH_FAILURES="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        for _ in range(outage):
            assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert (turn.fetch_failures, turn.not_found_streak) == (0, 0)
        # Polled again with the normal backoff, not at once.
        assert turn.poll_attempts == outage
        assert turn.next_poll_at is not None and turn.next_poll_at > clock()
        assert "not sent" in store.get_job(job_id).last_error

        assert await poll_now(app, job_id) == 1
        assert store.get_job(job_id).state is JobState.COMPLETED


async def test_the_next_answer_clears_the_not_sent_note(make_settings, clock):
    """A readable answer that leaves the turn's state as it was still ends the outage note
    on the job, although the unsent fetch changed no count."""
    running_answer = {**CREATED, "status": "queued"}
    vendor = Vendor([unsent(), httpx.Response(200, json=running_answer)])
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        assert "not sent" in store.get_job(job_id).last_error
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).state is JobState.QUEUED
        assert store.get_job(job_id).last_error is None


async def test_an_unsent_fetch_does_not_end_a_404_run(make_settings, clock):
    vendor = Vendor([gone(), unsent(), gone()])
    settings = make_settings(BROKER_FAKE_ENABLED="false", BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        for _ in range(2):
            assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).not_found_streak == 1
        assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.FAILED
        assert "404 for this turn 2 times in a row" in turn.error


async def test_an_unsent_fetch_does_not_end_a_failure_run(make_settings, clock):
    vendor = Vendor([broken(), unsent(), broken()])
    settings = make_settings(BROKER_FAKE_ENABLED="false", BROKER_POLL_MAX_FETCH_FAILURES="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        for _ in range(2):
            assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED and turn.fetch_failures == 1
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).state is JobState.FAILED


async def test_an_unsent_fetch_dropped_while_locked_does_not_end_a_404_run(make_settings, clock):
    vendor = Vendor([gone(), unsent(), gone()])
    settings = make_settings(BROKER_FAKE_ENABLED="false", BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        async with app.state.poller.locks.hold(job_id):
            assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).not_found_streak == 1
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).state is JobState.FAILED


async def test_an_unsent_cancel_counts_nowhere(make_settings, clock):
    vendor = Vendor([gone(), gone()], cancels=[unsent()])
    settings = make_settings(BROKER_FAKE_ENABLED="false", BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancel.status_code == 502, cancel.text
        turn = store.latest_turn(job_id)
        assert (turn.fetch_failures, turn.not_found_streak) == (1, 1)
        assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).state is JobState.FAILED
