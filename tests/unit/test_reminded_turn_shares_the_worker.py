"""A turn reminded during each of its fetches does not keep the worker to itself.

A fetch that started after a poll request answers it. An inbound event that arrives
while the fetch runs is a new request, due from its own time. With one worker, a turn
that got such an event during every fetch kept the time of a request its first fetch
had already answered, so the dispatcher chose it again ahead of a turn that was due
before every one of those events.
"""

from __future__ import annotations

import asyncio
import base64
import json

import pytest
from conftest import AUTH, running

from deferred_broker.providers.base import TurnHandle, TurnStatus
from deferred_broker.states import JobState
from deferred_broker.store import Store
from deferred_broker.webhooks import sign

SECRET = "whsec_" + base64.b64encode(b"reminded-turn-shares-worker-0123").decode()
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
EVENTS_DURING_FETCHES = 4


class Vendor:
    """OpenAI-shaped stub: creates get resp_1, resp_2, ...; each fetch is recorded and may
    run a callback while it is in flight; every response keeps running."""

    name = "openai"
    tiers = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self) -> None:
        self.created = 0
        self.fetched: list[str] = []
        self.during = None
        self.other_fetched = asyncio.Event()

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        self.created += 1
        return TurnHandle(f"resp_{self.created}", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id):
        self.fetched.append(vendor_id)
        if self.during is not None:
            await self.during(vendor_id)
        if vendor_id != "resp_1":
            self.other_fetched.set()
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


def delivery(vendor_id: str, ts: float, msg_id: str) -> tuple[bytes, dict[str, str]]:
    body = json.dumps({"type": "response.completed", "data": {"id": vendor_id}}).encode()
    stamp = int(ts)
    return body, {
        "webhook-id": msg_id,
        "webhook-timestamp": str(stamp),
        "webhook-signature": sign(SECRET, msg_id, stamp, body),
        "content-type": "application/json",
    }


async def remind(client, vendor_id: str, ts: float, msg_id: str) -> None:
    body, headers = delivery(vendor_id, ts, msg_id)
    answer = await client.post("/webhooks/openai", content=body, headers=headers)
    assert answer.json() == {"status": "scheduled"}, answer.text


async def test_events_during_fetches_do_not_keep_the_turn_ahead(make_settings, clock):
    settings = make_settings(
        OPENAI_WEBHOOK_SECRET=SECRET,
        BROKER_FAKE_ENABLED="false",
        BROKER_POLL_CONCURRENCY="1",
        BROKER_POLL_SCAN_SECONDS="0.05",
    )
    vendor = Vendor()
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        ids = []
        for _ in range(2):
            response = await client.post("/jobs", json=BODY, headers=AUTH)
            assert response.status_code == 202, response.text
            ids.append(store.latest_turn(response.json()["id"]).id)
        reminded, other = ids
        for turn_id in ids:
            store.update_turn(turn_id, next_poll_at=clock() + 10**6)
        await remind(client, "resp_1", clock(), "wh_0")
        # The other turn is due after the first event and before every later one.
        store.update_turn(other, next_poll_at=clock() + 1)
        clock.advance(2)

        sent = 0

        async def event_during_fetch(vendor_id: str) -> None:
            nonlocal sent
            if vendor_id == "resp_1" and sent < EVENTS_DURING_FETCHES:
                sent += 1
                clock.advance(1)
                await remind(client, "resp_1", clock(), f"wh_{sent}")

        vendor.during = event_during_fetch
        dispatcher = asyncio.create_task(app.state.poller.run())
        try:
            async with asyncio.timeout(10):
                await vendor.other_fetched.wait()
        finally:
            dispatcher.cancel()
            with pytest.raises(asyncio.CancelledError):
                await dispatcher

        assert vendor.fetched[:2] == ["resp_1", "resp_2"], vendor.fetched
        # The event that came in during the first fetch was not answered by it and is not
        # dropped: the turn is still due, from that event's time.
        assert store.get_turn(reminded).next_poll_at <= clock()
