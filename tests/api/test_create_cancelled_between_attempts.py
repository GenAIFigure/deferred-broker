"""A create cancelled while it waits to try again started nothing.

The HTTP layer tries a create again only after an attempt that could not have been
accepted: the vendor answered 429, or the request was never sent. A request cancelled
during that wait (the client went away, the server is stopping, the broker's own create
time limit ran out) therefore has a definite outcome: nothing started at the vendor.
It is recorded at zero cost as refused (some attempt got a 429) or not sent, a first
create's Idempotency-Key is released, and a continuation after it needs no
accept_unknown_outcome. Before, it was recorded as an unknown outcome.
"""

from __future__ import annotations

import asyncio

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker import api
from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

OPENAI_BASE = "https://openai.test/v1"
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")
COMPLETED = {**fixture("openai/get_completed.json"), "id": CREATED["id"]}


def busy() -> httpx.Response:
    return httpx.Response(429, json={"error": {"message": "slow down"}})


class Vendor:
    """Creates take their next scripted outcome (an exception to raise or a response),
    then answer as accepted; ``answered`` is set after each scripted outcome."""

    def __init__(self) -> None:
        self.creates: list = []
        self.answered = asyncio.Event()
        self.accepted = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            if self.creates:
                outcome = self.creates.pop(0)
                self.answered.set()
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome
            self.accepted += 1
            return httpx.Response(200, json={**CREATED, "id": f"resp_{self.accepted}"})
        vendor_id = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, json={**COMPLETED, "id": vendor_id})


def providers(vendor: Vendor) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=OPENAI_BASE, client=client)
    }


@pytest.fixture(autouse=True)
def long_backoff(monkeypatch):
    """The wait between attempts outlasts the test, so a cancellation lands in it."""
    monkeypatch.setattr(vendor_http, "CREATE_BACKOFF_SECONDS", 3600)


async def cancelled_in_backoff(vendor: Vendor, call) -> None:
    vendor.answered.clear()
    task = asyncio.create_task(call)
    answered = asyncio.create_task(vendor.answered.wait())
    await asyncio.wait({task, answered}, return_when=asyncio.FIRST_COMPLETED)
    if task.done():
        answered.cancel()
        pytest.fail(f"answered before the first attempt was refused: {task.result().text}")
    # The first attempt was refused; the create now waits for the next one.
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


FIRST_ATTEMPTS = {"429": (busy, "refused", "unbilled"), "not sent": (None, "not_sent", "not_sent")}


@pytest.mark.parametrize("first", list(FIRST_ATTEMPTS))
async def test_a_first_create_cancelled_between_attempts_started_nothing(
    make_settings, clock, first
):
    make, outcome, basis = FIRST_ATTEMPTS[first]
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.creates = [make() if make else httpx.ConnectError("refused")]
        await cancelled_in_backoff(vendor, client.post("/jobs", json=BODY, headers=keyed("k")))
        (summary,) = store.list_jobs()
        job = store.get_job(summary.job.id)
        turn = store.latest_turn(job.id)
        assert (job.state, turn.state, turn.vendor_id) == (JobState.FAILED, JobState.FAILED, None)
        assert (turn.create_outcome, turn.usage_basis) == (outcome, basis)
        assert turn.charge is not None and turn.charge.cost.tier_usd == 0
        assert "started nothing" in turn.error
        assert job.idempotency_key is None

        again = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert again.status_code == 202, again.text
        assert again.json()["id"] != job.id


async def test_a_follow_up_cancelled_between_attempts_needs_no_consent(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        assert await app.state.poller.run_once() == 1
        assert store.get_job(job_id).state is JobState.COMPLETED

        url = f"/jobs/{job_id}/continue"
        vendor.creates = [busy()]
        await cancelled_in_backoff(
            vendor, client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        )
        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.create_outcome) == (2, JobState.FAILED, "refused")
        assert turn.error.startswith("the vendor refused turn 2, so it started nothing")
        again = await client.post(url, json={"after_turn": 2, "input": "x"}, headers=AUTH)
        assert again.status_code == 202, again.text


async def test_the_create_time_limit_between_attempts_is_a_refusal(
    make_settings, clock, monkeypatch
):
    monkeypatch.setattr(api, "CREATE_CALL_LIMIT_SECONDS", 0.05)
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.creates = [busy()]
        answer = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert answer.status_code == 429, answer.text
        (summary,) = store.list_jobs()
        turn = store.latest_turn(summary.job.id)
        assert (turn.create_outcome, turn.usage_basis) == ("refused", "unbilled")
        assert store.get_job(summary.job.id).idempotency_key is None
