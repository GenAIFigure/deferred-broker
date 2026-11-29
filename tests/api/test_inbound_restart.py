"""An inbound OpenAI event asks for a fetch now. The request is stored with the turn, so a
lock holder that reschedules the turn (a cancel) cannot push it back, and a restart
before the next scan still polls the turn first."""

from __future__ import annotations

import asyncio
import base64
import json

from conftest import AUTH, running

from deferred_broker.providers.base import TurnHandle, TurnStatus
from deferred_broker.states import JobState
from deferred_broker.store import Store
from deferred_broker.webhooks import sign

SECRET = "whsec_" + base64.b64encode(b"inbound-restart-secret-0123456789").decode()


class Vendor:
    """OpenAI-shaped stub. A cancel waits on a gate and is accepted while the response
    keeps running; a fetch reports cancelled once the cancel went through."""

    name = "openai"
    tiers = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self, *, cancelled: bool = False) -> None:
        self.fetches = 0
        self.cancelled = cancelled
        self.gate = asyncio.Event()
        self.gate.set()
        self.cancelling = asyncio.Event()

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        return TurnHandle("resp_1", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id):
        self.fetches += 1
        if self.cancelled:
            return TurnStatus(JobState.CANCELLED, "cancelled")
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def cancel(self, vendor_id):
        self.cancelling.set()
        await self.gate.wait()
        self.cancelled = True
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


def delivery(ts: float, msg_id: str = "wh_1") -> tuple[bytes, dict[str, str]]:
    body = json.dumps({"type": "response.cancelled", "data": {"id": "resp_1"}}).encode()
    stamp = int(ts)
    return body, {
        "webhook-id": msg_id,
        "webhook-timestamp": str(stamp),
        "webhook-signature": sign(SECRET, msg_id, stamp, body),
        "content-type": "application/json",
    }


def inbound_settings(make_settings):
    return make_settings(OPENAI_WEBHOOK_SECRET=SECRET, BROKER_FAKE_ENABLED="false")


async def submit(client) -> str:
    body = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


async def test_a_reminder_received_during_a_cancel_survives_a_restart(make_settings, clock):
    """The event arrives while a cancel holds the job's lock. The cancel ends with the
    vendor still working and schedules a later poll, and the broker restarts before a
    scan restored the immediate poll. The webhook-id is kept, so the vendor's retry is
    acknowledged as a duplicate: the reminder was lost and retrieval did not advance.
    The cancel must keep the earlier immediate request, and the first scan after the
    restart must fetch the turn."""
    settings = inbound_settings(make_settings)
    vendor = Vendor()
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        turn = store.latest_turn(job_id)
        assert turn.next_poll_at > clock()

        vendor.gate.clear()
        cancel = asyncio.create_task(client.post(f"/jobs/{job_id}/cancel", headers=AUTH))
        await vendor.cancelling.wait()
        body, headers = delivery(clock())
        answer = await client.post("/webhooks/openai", content=body, headers=headers)
        assert answer.json() == {"status": "scheduled"}
        clock.advance(1)  # the cancel ends a moment later
        vendor.gate.set()
        assert (await cancel).status_code == 200
        after_cancel = store.get_turn(turn.id)
        assert after_cancel.state is JobState.CANCELLING
        assert after_cancel.next_poll_at <= clock()
        assert vendor.fetches == 0
    # Restart: nothing kept in memory survives, and no scan ran in between.

    vendor = Vendor(cancelled=True)
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store = app.state.store
        retry = await client.post("/webhooks/openai", content=body, headers=headers)
        assert retry.json() == {"status": "duplicate"}
        assert await app.state.poller.run_once() == 1
        assert vendor.fetches == 1
        assert store.get_job(job_id).state is JobState.CANCELLED


async def test_a_request_pushed_back_under_the_lock_is_restored_after_a_restart(
    make_settings, clock
):
    """Any lock holder that writes a later poll time after the event (not only a cancel):
    the request is stored with the turn, so a restart before the next scan restores it
    instead of losing it with the process memory."""
    settings = inbound_settings(make_settings)
    async with running(settings, providers={"openai": Vendor()}, clock=clock) as (client, app):
        store: Store = app.state.store
        poller = app.state.poller
        job_id = await submit(client)
        turn = store.latest_turn(job_id)
        body, headers = delivery(clock())
        async with poller.locks.hold(job_id):
            answer = await client.post("/webhooks/openai", content=body, headers=headers)
            assert answer.json() == {"status": "scheduled"}
            store.update_turn(turn.id, next_poll_at=clock() + 3600)

    vendor = Vendor()
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store = app.state.store
        assert store.get_turn(turn.id).next_poll_at <= clock()
        assert await app.state.poller.run_once() == 1
        assert vendor.fetches == 1
        # The fetch answered the request: the next poll backs off as usual.
        assert store.get_turn(turn.id).next_poll_at > clock()
        assert await app.state.poller.run_once() == 0
