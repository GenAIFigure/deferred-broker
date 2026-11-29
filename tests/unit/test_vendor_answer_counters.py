"""One rule counts every fetch answer for a turn, and a cancel answer shows existence.

The poller fails a turn after BROKER_POLL_MAX_NOT_FOUND 404 answers in a row, or after
BROKER_POLL_MAX_FETCH_FAILURES failed fetches in a row. Whether an answer counts is
decided by its HTTP outcome, not by whether its body could be parsed, and the same rule
applies to a fetch result that is recorded and to one dropped because a cancel holds the
job: any answer other than a 404 ends a run of 404 answers, and a 2xx ends a run of
failed fetches. The answer to a cancel counts only for the turn's existence: a 404 adds
to the 404 run and a 2xx ends it (test_cancel_answers_count_apart.py). Before, a fetch
dropped while the job was locked, or a cancel answer over the size limit, changed no
counter, so the answers around it counted as in a row and a live turn was failed.
"""

from __future__ import annotations

import json

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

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


def malformed() -> httpx.Response:
    """An HTTP 200 whose body is not JSON: the vendor answered, the status is unreadable."""
    return httpx.Response(200, content=b"<html>upstream page</html>")


def gone() -> httpx.Response:
    return httpx.Response(
        404, json={"error": {"message": "No response found", "type": "invalid_request_error"}}
    )


def broken() -> httpx.Response:
    return httpx.Response(500, json={"error": {"message": "internal error"}})


class Vendor:
    """An OpenAI endpoint: a create answers queued; fetches and cancels take their next
    scripted answer."""

    def __init__(self, fetches: list[httpx.Response], cancels: list[httpx.Response] = ()):
        self.fetches = list(fetches)
        self.cancels = list(cancels)
        self.fetch_calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return httpx.Response(200, json=CREATED)
        if request.method == "POST" and request.url.path.endswith("/cancel"):
            return self.cancels.pop(0)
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


def settings_for(make_settings, **env: str):
    return make_settings(
        BROKER_FAKE_ENABLED="false", BROKER_VENDOR_MAX_RESPONSE_BYTES=str(SMALL), **env
    )


async def poll_now(app, job_id: str) -> int:
    store: Store = app.state.store
    turn = store.latest_turn(job_id)
    store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


async def poll_while_locked(app, job_id: str) -> None:
    """Poll while another request holds the job's lock: the poller drops the result."""
    async with app.state.poller.locks.hold(job_id):
        assert await poll_now(app, job_id) == 1


async def submit(client) -> str:
    response = await client.post("/jobs", json=BODY, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


async def test_a_malformed_answer_dropped_while_locked_ends_the_404_run(make_settings, clock):
    vendor = Vendor([gone(), malformed(), gone()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        await poll_while_locked(app, job_id)
        assert await poll_now(app, job_id) == 1

        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.not_found_streak == 1
        assert turn.next_poll_at is not None
    assert vendor.fetch_calls == 3


async def test_a_recorded_malformed_answer_ends_the_404_run(make_settings, clock):
    vendor = Vendor([gone(), malformed(), gone()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        for _ in range(3):
            assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.not_found_streak == 1


async def test_a_readable_answer_dropped_while_locked_ends_the_failure_run(make_settings, clock):
    vendor = Vendor([broken(), running_answer(), broken()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_FETCH_FAILURES="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        await poll_while_locked(app, job_id)
        assert await poll_now(app, job_id) == 1

        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.fetch_failures == 1
        assert turn.next_poll_at is not None


async def test_an_oversized_cancel_answer_ends_the_404_run(make_settings, clock):
    """The vendor answers the cancel with an HTTP 200 over the size limit: the cancel's
    outcome is unknown (502), but the vendor still has the turn."""
    vendor = Vendor([gone(), gone()], cancels=[big()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        assert await poll_now(app, job_id) == 1
        cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancel.status_code == 502, cancel.text
        assert await poll_now(app, job_id) == 1

        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED, turn.error
        assert turn.not_found_streak == 1


async def test_a_404_answer_to_a_cancel_counts_in_the_run(make_settings, clock):
    """The same rule in the other direction: a cancel answered 404 is a 404 for the
    vendor id, so with a fetch 404 after it the turn has two in a row."""
    vendor = Vendor([gone()], cancels=[gone()])
    settings = settings_for(make_settings, BROKER_POLL_MAX_NOT_FOUND="2")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancel.status_code == 409, cancel.text
        assert store.latest_turn(job_id).not_found_streak == 1
        assert await poll_now(app, job_id) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.FAILED
        assert "404 for this turn 2 times in a row" in turn.error
