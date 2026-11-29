"""A create answer with a usable vendor id but an unreadable rest: the id is kept, the
turn is polled, and the job is not failed while a billable vendor job may run."""

from __future__ import annotations

import json

import httpx
import pytest
import respx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.providers.base import ProviderError, TurnStatus, handle_from_create
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

BASE = "https://openai.test/v1"
# A valid id, and a usage block the adapter cannot read (details must be an object).
# A message whose content is not a list: the parser cannot read it. (A malformed usage
# object no longer serves here: it now makes the usage unknown instead of failing.)
UNREADABLE = {
    "id": "resp_kept",
    "status": "queued",
    "output": [{"type": "message", "content": 5}],
}
COMPLETED = {**fixture("openai/get_completed.json"), "id": "resp_kept"}


def openai() -> dict:
    return {"openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=BASE)}


def test_the_parse_error_carries_the_vendor_id():
    def broken(data):
        raise AttributeError("no")

    with pytest.raises(ProviderError) as info:
        handle_from_create(UNREADABLE, broken)
    assert info.value.vendor_id == "resp_kept"
    # A caller that ignores the id still treats the create as outcome unknown.
    assert info.value.outcome_unknown and "AttributeError" in info.value.message
    with pytest.raises(ProviderError) as without:
        handle_from_create({"status": "queued"}, lambda d: TurnStatus(JobState.QUEUED, "queued"))
    assert without.value.vendor_id is None


@respx.mock
async def test_an_unreadable_create_answer_keeps_the_id_and_polls_it(make_settings, clock):
    respx.post(f"{BASE}/responses").respond(200, json=UNREADABLE)
    get = respx.get(f"{BASE}/responses/resp_kept").respond(200, json=COMPLETED)
    endpoints = json.dumps({"https://hooks.example.com": "whsec_c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0"})
    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)
    async with running(settings, providers=openai(), clock=clock) as (client, app):
        body = {
            "provider": "openai",
            "model": "gpt-6.2-astra",
            "input": "hi",
            "tier": "8h",
            "webhook_url": "https://hooks.example.com/in",
        }
        headers = {**AUTH, "Idempotency-Key": "order-7"}
        response = await client.post("/jobs", json=body, headers=headers)
        assert response.status_code == 202, response.text
        view = response.json()
        assert view["state"] == "queued"
        assert "could not be parsed (TypeError)" in view["last_error"]
        assert "reads the status from the vendor" in view["last_error"]
        store: Store = app.state.store
        turn = store.latest_turn(view["id"])
        assert (turn.state, turn.vendor_id) == (JobState.QUEUED, "resp_kept")
        assert turn.next_poll_at == clock()  # polled at once, not after the window delay
        assert store.deliveries_for_job(view["id"]) == []  # no job.failed: it is not failed
        # The vendor accepted it, so the key stays bound to this job.
        repeat = await client.post("/jobs", json=body, headers=headers)
        assert repeat.status_code == 200 and repeat.json()["id"] == view["id"]

        assert await app.state.poller.run_once() == 1
        assert get.call_count == 1
        done = store.get_job(view["id"])
        assert done.state is JobState.COMPLETED and done.last_error is None
        assert [d.event_type for d in store.deliveries_for_job(view["id"])] == ["job.completed"]


@respx.mock
async def test_an_unreadable_follow_up_answer_keeps_the_id(make_settings, clock):
    first = {**fixture("openai/derived_create_queued.json"), "id": "resp_first"}
    respx.post(f"{BASE}/responses").mock(
        side_effect=[httpx.Response(200, json=first), httpx.Response(200, json=UNREADABLE)]
    )
    respx.get(f"{BASE}/responses/resp_first").respond(
        200, json={**fixture("openai/get_completed.json"), "id": "resp_first"}
    )
    respx.get(f"{BASE}/responses/resp_kept").respond(200, json=COMPLETED)
    async with running(make_settings(), providers=openai(), clock=clock) as (client, app):
        body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "8h"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        store: Store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        assert store.get_job(job_id).state is JobState.COMPLETED

        response = await client.post(
            f"/jobs/{job_id}/continue", json={"after_turn": 1, "input": "more"}, headers=AUTH
        )
        assert response.status_code == 202, response.text
        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.vendor_id) == (2, JobState.QUEUED, "resp_kept")
        assert turn.next_poll_at == clock()
        assert await app.state.poller.run_once() == 1
        assert store.get_job(job_id).state is JobState.COMPLETED
        assert store.latest_turn(job_id).state is JobState.COMPLETED
