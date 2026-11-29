import asyncio
import base64
import json

import pytest
import respx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.providers.base import TurnHandle, TurnStatus
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.webhooks import sign

BASE = "https://openai.test/v1"
SECRET = "whsec_" + base64.b64encode(b"inbound-secret-bytes-0123456789").decode()
RID = fixture("openai/get_completed.json")["id"]


def signed(
    event: dict, ts: int, secret: str = SECRET, msg_id: str = "wh_test_1"
) -> tuple[bytes, dict[str, str]]:
    body = json.dumps(event).encode()
    headers = {
        "webhook-id": msg_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": sign(secret, msg_id, ts, body),
        "content-type": "application/json",
    }
    return body, headers


def event(response_id: str = RID, kind: str = "completed") -> dict:
    sample = fixture(f"openai/webhook_response_{kind}.json")
    sample["data"]["id"] = response_id
    return sample


@pytest.fixture
def openai_mock():
    with respx.mock(assert_all_called=False) as mock:
        mock.post(f"{BASE}/responses").respond(
            200, json=fixture("openai/derived_create_queued.json")
        )
        mock.get(f"{BASE}/responses/{RID}").respond(200, json=fixture("openai/get_completed.json"))
        yield mock


def providers():
    return {"openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=BASE)}


async def submit(client):
    body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "8h"}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()


async def test_disabled_without_secret(make_settings, clock):
    async with running(make_settings(), providers=providers(), clock=clock) as (client, _):
        body, headers = signed(event(), int(clock()))
        response = await client.post("/webhooks/openai", content=body, headers=headers)
        assert response.status_code == 404


async def test_valid_event_schedules_refetch_only(make_settings, clock, openai_mock):
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET)
    async with running(settings, providers=providers(), clock=clock) as (client, app):
        job = await submit(client)
        turn = app.state.store.latest_turn(job["id"])
        assert turn.next_poll_at > clock()  # 8h window: first poll is minutes away

        body, headers = signed(event(), int(clock()))
        response = await client.post("/webhooks/openai", content=body, headers=headers)
        assert response.json() == {"status": "scheduled"}
        # The event alone does not change state.
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "queued"
        assert await app.state.poller.run_once() == 1
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert openai_mock.calls.last.request.method == "GET"


async def test_payload_type_is_not_trusted(make_settings, clock, openai_mock):
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET)
    async with running(settings, providers=providers(), clock=clock) as (client, app):
        job = await submit(client)
        body, headers = signed(event(kind="failed"), int(clock()))
        await client.post("/webhooks/openai", content=body, headers=headers)
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"  # what the vendor API says, not the event type


async def test_invalid_and_stale_signatures_rejected(make_settings, clock, openai_mock):
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET)
    async with running(settings, providers=providers(), clock=clock) as (client, _):
        await submit(client)
        now = int(clock())
        body, headers = signed(event(), now)
        bad = {**headers, "webhook-signature": "v1,AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}
        assert (await client.post("/webhooks/openai", content=body, headers=bad)).status_code == 400
        tampered = body.replace(b"completed", b"cancelled")
        response = await client.post("/webhooks/openai", content=tampered, headers=headers)
        assert response.status_code == 400
        stale_body, stale = signed(event(), now - 301)
        response = await client.post("/webhooks/openai", content=stale_body, headers=stale)
        assert response.status_code == 400
        future_body, future = signed(event(), now + 301)
        response = await client.post("/webhooks/openai", content=future_body, headers=future)
        assert response.status_code == 400
        other_body, other = signed(event(), now, secret="whsec_" + base64.b64encode(b"x").decode())
        response = await client.post("/webhooks/openai", content=other_body, headers=other)
        assert response.status_code == 400
        assert (await client.post("/webhooks/openai", content=body)).status_code == 400


async def test_unknown_response_id_is_ignored(make_settings, clock):
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET)
    async with running(settings, providers=providers(), clock=clock) as (client, _):
        body, headers = signed(event("resp_unknown"), int(clock()))
        response = await client.post("/webhooks/openai", content=body, headers=headers)
        assert response.status_code == 200
        assert response.json() == {"status": "ignored"}
        # A different delivery has its own webhook-id; the same id would be a duplicate.
        other, other_headers = signed(
            {"type": "batch.completed", "data": {"id": "b"}}, int(clock()), msg_id="wh_test_2"
        )
        response = await client.post("/webhooks/openai", content=other, headers=other_headers)
        assert response.json() == {"status": "ignored"}


class GatedFetch:
    """OpenAI-shaped stub: a fetch waits on a gate and then reports in_progress."""

    name = "openai"
    tiers = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self) -> None:
        self.gate = asyncio.Event()
        self.fetching = asyncio.Event()

    async def submit(self, request):
        return TurnHandle("resp_gated", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id):
        self.fetching.set()
        await self.gate.wait()
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def test_event_during_an_in_flight_fetch_is_not_lost(make_settings, clock):
    vendor = GatedFetch()
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET, BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        job = await submit(client)
        store = app.state.store
        turn = store.latest_turn(job["id"])
        store.update_turn(turn.id, next_poll_at=clock())
        poll = asyncio.create_task(app.state.poller.run_once())
        await vendor.fetching.wait()

        body, headers = signed(event("resp_gated"), int(clock()))
        response = await client.post("/webhooks/openai", content=body, headers=headers)
        assert response.json() == {"status": "scheduled"}
        vendor.gate.set()
        await poll
        # The answer of the older fetch must not push the re-fetch back.
        assert store.get_turn(turn.id).next_poll_at == clock()


async def test_followups_send_the_continuation_id_only_if_the_first_turn_did(
    make_settings, clock, openai_mock
):
    async with running(make_settings(), providers=providers(), clock=clock) as (client, app):
        sent = {}
        for turns in (1, 2):
            body = {
                "provider": "openai",
                "model": "gpt-6.2-astra",
                "input": "hi",
                "tier": "8h",
                "turns_expected": turns,
            }
            job = (await client.post("/jobs", json=body, headers=AUTH)).json()
            first = json.loads(openai_mock.calls.last.request.content)
            turn = app.state.store.latest_turn(job["id"])
            app.state.store.update_turn(turn.id, next_poll_at=clock())
            await app.state.poller.run_once()
            url = f"/jobs/{job['id']}/continue"
            response = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
            assert response.status_code == 202, response.text
            followup = json.loads(openai_mock.calls.last.request.content)
            assert "previous_response_id" in followup
            sent[turns] = (first["background_options"], followup["background_options"])
        assert sent[1] == ({"completion_window": "8h"}, {"completion_window": "8h"})
        first, followup = sent[2]
        assert first == followup
        assert first["continuation_id"].startswith("broker-job_")
