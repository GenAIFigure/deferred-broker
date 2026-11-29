"""A create that never got a connection started nothing; one that may have been sent did not.

The HTTP layer marks a create ``not_sent`` only when no attempt can have reached the
vendor (no pool slot, no connection), and reports a 429 that an earlier attempt got as
the vendor's refusal. The broker records both as started nothing: no cost, the first
create's Idempotency-Key is released, a follow-up needs no accept_unknown_outcome. They
stay distinct in ``usage_basis``. A series in which one attempt may have been sent is an
unknown outcome, with the key kept and the consent asked for.
"""

from __future__ import annotations

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

OPENAI_BASE = "https://openai.test/v1"
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")
COMPLETED = {**fixture("openai/get_completed.json"), "id": CREATED["id"]}


class Vendor:
    """Creates take their next scripted outcome (an exception to raise or a response),
    then answer as accepted; every fetch answers completed."""

    def __init__(self) -> None:
        self.creates: list = []
        self.sent = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            outcome = self.creates.pop(0) if self.creates else None
            if isinstance(outcome, Exception):
                raise outcome
            self.sent += 1
            if outcome is not None:
                return outcome
            return httpx.Response(200, json={**CREATED, "id": f"resp_{self.sent}"})
        vendor_id = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, json={**COMPLETED, "id": vendor_id})


def providers(vendor: Vendor) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=OPENAI_BASE, client=client)
    }


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr(vendor_http, "CREATE_BACKOFF_SECONDS", 0)


def unsent() -> list:
    return [httpx.PoolTimeout("no free connection") for _ in range(vendor_http.CREATE_ATTEMPTS)]


def refused_then_unsent() -> list:
    return [httpx.Response(429, json={"error": {"message": "slow down"}})] + [
        httpx.ConnectError("refused") for _ in range(vendor_http.CREATE_ATTEMPTS - 1)
    ]


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


@pytest.mark.parametrize(
    ("script", "status", "basis"),
    [(unsent, 502, "not_sent"), (refused_then_unsent, 429, "unbilled")],
    ids=["never sent", "refused, then never sent"],
)
async def test_a_first_create_that_started_nothing_releases_its_key(
    make_settings, clock, script, status, basis
):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.creates = script()
        failed = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert failed.status_code == status, failed.text
        (summary,) = store.list_jobs()
        job = store.get_job(summary.job.id)
        assert job.state is JobState.FAILED and job.idempotency_key is None
        turn = store.latest_turn(job.id)
        assert turn.usage_basis == basis
        assert turn.charge is not None and turn.charge.cost.tier_usd == 0
        savings = (await client.get("/savings", headers=AUTH)).json()
        assert savings["totals"] == []
        (row,) = savings["unconfirmed"]
        assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (0, 1)

        again = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert again.status_code == 202, again.text
        assert again.json()["id"] != job.id


async def test_a_first_create_that_may_have_been_sent_keeps_its_key(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, _app):
        vendor.creates = [httpx.PoolTimeout("no slot"), httpx.WriteError("broken")]
        failed = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert failed.status_code == 502, failed.text
        again = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert again.status_code == 200 and again.json()["state"] == "failed"
        assert vendor.sent == 0


async def completed_job(client, app, clock) -> str:
    store: Store = app.state.store
    job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
    store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
    assert await app.state.poller.run_once() == 1
    assert store.get_job(job_id).state is JobState.COMPLETED
    return job_id


async def test_a_follow_up_that_never_got_a_connection_needs_no_consent(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        vendor.creates = unsent()
        failed = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert failed.status_code == 502, failed.text
        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.vendor_id, turn.usage_basis) == (2, None, "not_sent")

        again = await client.post(url, json={"after_turn": 2, "input": "more"}, headers=AUTH)
        assert again.status_code == 202, again.text
        assert vendor.sent == 2


async def test_a_follow_up_that_may_have_been_sent_asks_for_consent(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        vendor.creates = [httpx.PoolTimeout("no slot"), httpx.WriteError("broken")]
        failed = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert failed.status_code == 502, failed.text
        plain = await client.post(url, json={"after_turn": 2, "input": "more"}, headers=AUTH)
        assert plain.status_code == 409, plain.text
        assert "unknown create outcome" in plain.json()["detail"]
