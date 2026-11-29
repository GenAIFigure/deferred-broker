"""An inbound event keeps its place in the poll queue until a fetch answers it.

The poller serves due turns oldest first. A turn asked for by an inbound event is due
from the time of the first open request: a second event for the same turn, and a scan
that brings back a request a later write pushed back, must not move it to the current
time, behind every turn that came due since. With one worker and steady due work, that
move happened on every scan and the turn was never fetched.
"""

from __future__ import annotations

import base64
import json

from conftest import AUTH, running

from deferred_broker.providers.base import TurnHandle, TurnStatus
from deferred_broker.states import JobState
from deferred_broker.store import Store
from deferred_broker.webhooks import sign

SECRET = "whsec_" + base64.b64encode(b"inbound-reminder-order-0123456789").decode()
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
OTHERS = 4


class Vendor:
    """OpenAI-shaped stub: each create gets the next vendor id, each fetch is recorded in
    order and reports the response still running."""

    name = "openai"
    tiers = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self) -> None:
        self.created = 0
        self.fetched: list[str] = []

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        self.created += 1
        return TurnHandle(f"resp_{self.created}", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id):
        self.fetched.append(vendor_id)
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


def one_worker(make_settings):
    return make_settings(
        OPENAI_WEBHOOK_SECRET=SECRET, BROKER_FAKE_ENABLED="false", BROKER_POLL_CONCURRENCY="1"
    )


async def remind(client, vendor_id: str, ts: float, msg_id: str) -> None:
    body, headers = delivery(vendor_id, ts, msg_id)
    answer = await client.post("/webhooks/openai", content=body, headers=headers)
    assert answer.json() == {"status": "scheduled"}, answer.text


async def submit_turns(client, store: Store, count: int) -> list[int]:
    ids = []
    for _ in range(count):
        response = await client.post("/jobs", json=BODY, headers=AUTH)
        assert response.status_code == 202, response.text
        ids.append(store.latest_turn(response.json()["id"]).id)
    return ids


def due_after(store: Store, turn_ids: list[int], start: float) -> None:
    """The other turns come due one second apart, all after the first reminder."""
    for offset, turn_id in enumerate(turn_ids, start=1):
        store.update_turn(turn_id, next_poll_at=start + offset)


async def test_a_second_reminder_keeps_the_first_request_time(make_settings, clock):
    vendor = Vendor()
    async with running(one_worker(make_settings), providers={"openai": vendor}, clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        target, *others = await submit_turns(client, store, 1 + OTHERS)
        clock.advance(1)
        asked = clock()
        await remind(client, "resp_1", asked, "wh_1")
        due_after(store, others, asked)
        clock.advance(10)
        await remind(client, "resp_1", clock(), "wh_2")
        assert store.get_turn(target).next_poll_at == asked

        clock.advance(10)
        assert await app.state.poller.run_once() == OTHERS
        # One worker, OTHERS turns due since the first reminder: the reminded turn is
        # the oldest due and is fetched first.
        assert vendor.fetched[0] == "resp_1", vendor.fetched


async def test_a_restored_request_keeps_its_request_time(make_settings, clock):
    """A write under the job's lock pushed the reminded turn's next poll later; the scan
    brings it back to the time it was asked for, not to the time of the scan."""
    vendor = Vendor()
    async with running(one_worker(make_settings), providers={"openai": vendor}, clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        target, *others = await submit_turns(client, store, 1 + OTHERS)
        job_id = store.get_turn(target).job_id
        clock.advance(1)
        asked = clock()
        async with app.state.poller.locks.hold(job_id):
            await remind(client, "resp_1", asked, "wh_1")
            store.update_turn(target, next_poll_at=asked + 3600)
        due_after(store, others, asked)

        clock.advance(20)
        assert await app.state.poller.run_once() == OTHERS
        assert vendor.fetched[0] == "resp_1", vendor.fetched


async def test_a_reminded_turn_is_not_starved_by_steady_due_work(make_settings, clock):
    """Two events for the turn, then scans with one worker that each find a full pass of
    other turns due shortly before the scan. The reminded turn is due from its first
    event, so the first scan fetches it; it is not pushed behind the new work every scan."""
    vendor = Vendor()
    async with running(one_worker(make_settings), providers={"openai": vendor}, clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        poller = app.state.poller
        target, *others = await submit_turns(client, store, 1 + OTHERS)
        clock.advance(1)
        await remind(client, "resp_1", clock(), "wh_1")
        clock.advance(1)
        await remind(client, "resp_1", clock(), "wh_2")
        scans = 0
        for _ in range(5):
            clock.advance(5)
            for rank, other in enumerate(others):
                store.update_turn(other, next_poll_at=clock() - 1 + rank / 10)
            scans += 1
            assert await poller.run_once() == OTHERS
            if "resp_1" in vendor.fetched:
                break
        assert "resp_1" in vendor.fetched, f"not fetched in {scans} scans: {vendor.fetched}"
        assert (scans, vendor.fetched[0]) == (1, "resp_1"), vendor.fetched
        assert store.get_turn(target).state is JobState.IN_PROGRESS
