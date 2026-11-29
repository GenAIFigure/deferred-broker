"""A request task cancelled while the vendor create is outstanding (the client went away,
the server is stopping): the attempt is recorded as an unknown outcome before the
cancellation goes on, and no continuation is accepted after a turn still in submitting.
Two vendor creates must never come from one interrupted request."""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest
from conftest import AUTH, running

from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

HOOK = "https://hooks.example.com/broker"
HOOK_KEY = "whsec_c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0"


class Vendor(FakeProvider):
    """Creates wait on a gate; each create is counted, follow-ups with their predecessor."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.entered = asyncio.Event()
        self.submits = 0
        self.continued: list[str] = []

    async def submit(self, request):
        self.submits += 1
        self.entered.set()
        await self.gate.wait()
        return await super().submit(request)

    async def continue_(self, previous_vendor_id, request):
        self.continued.append(previous_vendor_id)
        self.entered.set()
        await self.gate.wait()
        return await super().continue_(previous_vendor_id, request)


async def drive(app, clock, seconds: float = 6 * RUN_FOR, step: float = 30) -> None:
    for _ in range(int(seconds / step)):
        clock.advance(step)
        await app.state.poller.run_once()


async def completed_job(client, app, clock) -> str:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
    await drive(app, clock)
    assert app.state.store.get_job(job_id).state is JobState.COMPLETED
    return job_id


async def cancel_during_create(vendor: Vendor, call) -> None:
    """Run the request in its own task and cancel that task while the create waits."""
    vendor.gate.clear()
    vendor.entered.clear()
    task = asyncio.create_task(call)
    await vendor.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    vendor.gate.set()


async def test_a_successor_of_a_turn_still_submitting_is_refused(make_settings, clock, monkeypatch):
    """The request task is cancelled while the vendor create of turn 2 is outstanding, and
    the job's lock is released while turn 2 still says submitting (here because the
    outcome cannot be written). A request with a new Idempotency-Key that names turn 2
    must get 409 and must not call the vendor again on the same predecessor: the vendor
    may have accepted the first create, so a second one could bill twice."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"
        body = {"after_turn": 1, "input": "x"}

        def broken(*args, **kwargs):
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(store, "set_job_error", broken)
        await cancel_during_create(
            vendor, client.post(url, json=body, headers={**AUTH, "Idempotency-Key": "a"})
        )
        monkeypatch.undo()
        reserved = store.latest_turn(job_id)
        assert (reserved.seq, reserved.state) == (2, JobState.SUBMITTING)
        assert not app.state.poller.locks.is_busy(job_id)

        successor = await client.post(
            url,
            json={"after_turn": 2, "input": "x"},
            headers={**AUTH, "Idempotency-Key": "b"},
        )
        assert successor.status_code == 409, successor.text
        assert "turn 2" in successor.text and "submitting" in successor.text
        # The same key again: told that turn 2 has no outcome yet, nothing sent.
        replay = await client.post(url, json=body, headers={**AUTH, "Idempotency-Key": "a"})
        assert replay.status_code == 409 and "turn 2" in replay.text
        assert vendor.continued == [first_vendor_id]
        assert [t.seq for t in store.turns_for_job(job_id)] == [1, 2]


async def test_a_cancelled_follow_up_create_is_recorded_as_an_unknown_outcome(make_settings, clock):
    """Cancelling the request task while the vendor create of turn 2 is outstanding: before
    the cancellation goes on, turn 2 is stored failed with the outcome unknown note and
    the job's last_error says the same, in one transaction. The lock is never free while
    the reservation says submitting, and a blind retry (the same key, or the old
    after_turn) starts no second create."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"
        body = {"after_turn": 1, "input": "x"}
        key = {**AUTH, "Idempotency-Key": "a"}
        await cancel_during_create(vendor, client.post(url, json=body, headers=key))

        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.vendor_id) == (2, JobState.FAILED, None)
        assert turn.error.startswith("the outcome of turn 2 is unknown")
        # The record says what happened; how to continue is in the answers that send
        # nothing (the replay below), derived from the job as it is then.
        assert "cancelled" in turn.error and "after_turn" not in turn.error
        assert turn.finished_at == clock()
        job = store.get_job(job_id)
        assert job.state is JobState.COMPLETED
        assert job.last_error == turn.error and job.updated_at == turn.updated_at
        assert not app.state.poller.locks.is_busy(job_id)

        replay = await client.post(url, json=body, headers=key)
        assert replay.status_code == 409 and "nothing was sent again" in replay.text
        assert "after_turn 2 with a new Idempotency-Key and accept_unknown_outcome" in replay.text
        stale = await client.post(url, json=body, headers=AUTH)
        assert stale.status_code == 409 and "the latest is turn 2 (failed)" in stale.text
        assert vendor.continued == [first_vendor_id]


async def test_a_cancelled_first_create_fails_the_job_as_an_unknown_outcome(make_settings, clock):
    """POST /jobs: cancelling the request task while the vendor create is outstanding left
    the job in submitting until a restart. Now the job and its first turn are failed with
    an unknown outcome and job.failed is queued, in one transaction, before the
    cancellation goes on. The Idempotency-Key stays bound: a retry with it answers with
    the failed job and starts no second create."""
    vendor = Vendor(clock)
    settings = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=json.dumps({"https://hooks.example.com": HOOK_KEY})
    )
    async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "soonest",
            "webhook_url": HOOK,
        }
        key = {**AUTH, "Idempotency-Key": "order-1"}
        await cancel_during_create(vendor, client.post("/jobs", json=body, headers=key))

        [summary] = store.list_jobs()
        job = store.get_job(summary.job.id)
        [turn] = store.turns_for_job(job.id)
        assert job.state is JobState.FAILED and turn.state is JobState.FAILED
        assert "outcome unknown" in job.last_error and "check the vendor console" in job.last_error
        assert turn.error == job.last_error and turn.finished_at == clock()
        [delivery] = store.deliveries_for_job(job.id)
        assert (delivery.event_type, delivery.state) == ("job.failed", "pending")
        assert json.loads(delivery.payload)["summary"]["error"] == job.last_error

        retry = await client.post("/jobs", json=body, headers=key)
        assert retry.status_code == 200 and retry.json()["id"] == job.id
        assert retry.json()["state"] == "failed"
        assert vendor.submits == 1
