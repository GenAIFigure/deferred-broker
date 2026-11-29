"""Continuing past a turn whose vendor create has an unknown outcome needs explicit consent.

A follow-up is sent after the newest turn the vendor accepted. When an attempt after that
turn failed with an unknown create outcome (the create timed out, failed in a way that
does not prove a refusal, or its request was cancelled), the vendor may have accepted it
on the same predecessor, and a new create could start and bill a second turn. A caller
that read the job while that attempt was still submitting, and whose request arrives once
the failure is recorded, cannot be told from a caller that saw the failure and decided to
continue. So the broker refuses with 409 unless the request sets
``accept_unknown_outcome``. A turn the vendor refused started nothing and needs no consent.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

import pytest
from conftest import AUTH, running

from deferred_broker.poller import JobLocks
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store


class Vendor(FakeProvider):
    """Follow-up creates wait on a gate, are counted with their predecessor, and raise
    ``error`` when it is set."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.entered = asyncio.Event()
        self.error: ProviderError | None = None
        self.continued: list[str] = []

    async def continue_(self, previous_vendor_id, request):
        self.continued.append(previous_vendor_id)
        self.entered.set()
        await self.gate.wait()
        if self.error is not None:
            raise self.error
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


@dataclass
class Waiters:
    """Counts the callers that found a job's lock held, so they wait in its queue."""

    count: int = 0
    changed: asyncio.Event = field(default_factory=asyncio.Event)


def watch_waiters(monkeypatch, locks: JobLocks) -> Waiters:
    waiters = Waiters()
    hold = locks.hold

    def watched(job_id: str):
        # No await from this call to the caller's place in the lock's queue.
        if locks.is_held(job_id):
            waiters.count += 1
            waiters.changed.set()
        return hold(job_id)

    monkeypatch.setattr(locks, "hold", watched)
    return waiters


async def until_waiting(waiters: Waiters, task: asyncio.Task, count: int) -> None:
    """Return once ``count`` callers wait for a held lock, or once ``task`` has ended."""
    async with asyncio.timeout(10):
        while waiters.count < count and not task.done():
            waiters.changed.clear()
            signal = asyncio.ensure_future(waiters.changed.wait())
            try:
                await asyncio.wait({task, signal}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                signal.cancel()


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


async def cancel_during_create(vendor: Vendor, call) -> None:
    vendor.gate.clear()
    vendor.entered.clear()
    task = asyncio.create_task(call)
    await vendor.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    vendor.gate.set()


async def test_a_request_that_raced_the_failure_is_refused(make_settings, clock):
    """B reads the job while turn 2 is submitting and names it. A's request is cancelled
    and turn 2 is recorded failed with an unknown outcome before B's request arrives. B
    did not see that outcome and did not accept it: no second create on turn 1."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"

        vendor.gate.clear()
        vendor.entered.clear()
        first = asyncio.create_task(
            client.post(url, json={"after_turn": 1, "input": "x"}, headers=keyed("a"))
        )
        await vendor.entered.wait()
        seen = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()["turns"][-1]
        assert (seen["seq"], seen["state"]) == (2, "submitting")
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        vendor.gate.set()
        assert store.latest_turn(job_id).state is JobState.FAILED

        answer = await client.post(url, json={"after_turn": 2, "input": "y"}, headers=keyed("b"))
        assert answer.status_code == 409, answer.text
        detail = answer.json()["detail"]
        assert detail.startswith("turn 2 failed with an unknown create outcome")
        assert "accept_unknown_outcome true" in detail
        assert vendor.continued == [first_vendor_id]
        assert [t.seq for t in store.turns_for_job(job_id)] == [1, 2]


async def test_a_retry_that_accepts_the_unknown_outcome_is_sent(make_settings, clock):
    """The deliberate retry: the same request with accept_unknown_outcome true is sent
    after turn 1, the newest turn the vendor accepted. The stored note says how."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"
        await cancel_during_create(
            vendor, client.post(url, json={"after_turn": 1, "input": "x"}, headers=keyed("a"))
        )
        failed = store.latest_turn(job_id)
        assert failed.error.startswith("the outcome of turn 2 is unknown")
        plain = await client.post(url, json={"after_turn": 2, "input": "x"}, headers=keyed("p"))
        assert plain.status_code == 409 and "accept_unknown_outcome true" in plain.text

        retry = {"after_turn": 2, "input": "x", "accept_unknown_outcome": True}
        answer = await client.post(url, json=retry, headers=keyed("b"))
        assert answer.status_code == 202, answer.text
        assert answer.json()["continuation"]["seq"] == 3
        assert vendor.continued == [first_vendor_id, first_vendor_id]
        # The same key and body again: replayed, nothing sent.
        again = await client.post(url, json=retry, headers=keyed("b"))
        assert again.status_code == 200 and again.json()["continuation"]["seq"] == 3
        assert len(vendor.continued) == 2


async def test_a_refused_turn_needs_no_consent(make_settings, clock):
    """The vendor refused turn 2 (HTTP 400), so it started nothing: a continuation after
    it is sent without accept_unknown_outcome."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"
        vendor.error = ProviderError("fetch failed, HTTP 400: invalid input", status_code=400)
        refused = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        assert refused.status_code == 422, refused.text
        assert store.latest_turn(job_id).error.startswith("the vendor refused turn 2")

        vendor.error = None
        answer = await client.post(url, json={"after_turn": 2, "input": "y"}, headers=AUTH)
        assert answer.status_code == 202, answer.text
        assert vendor.continued == [first_vendor_id, first_vendor_id]


async def test_an_unknown_attempt_counts_until_a_turn_is_accepted(make_settings, clock):
    """Turn 2 has an unknown outcome; the accepted retry, turn 3, is refused by the
    vendor. A continuation after turn 3 is sent after turn 1 again, past turn 2, so it
    needs the consent as well; once the vendor accepted a newer turn it does not."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        await cancel_during_create(
            vendor, client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        )
        vendor.error = ProviderError("HTTP 400: invalid input", status_code=400)
        retry = {"after_turn": 2, "input": "x", "accept_unknown_outcome": True}
        assert (await client.post(url, json=retry, headers=AUTH)).status_code == 422
        assert store.latest_turn(job_id).error.startswith("the vendor refused turn 3")

        vendor.error = None
        plain = await client.post(url, json={"after_turn": 3, "input": "y"}, headers=AUTH)
        assert plain.status_code == 409, plain.text
        assert plain.json()["detail"].startswith("turn 2 failed with an unknown create outcome")
        accepted = {"after_turn": 3, "input": "y", "accept_unknown_outcome": True}
        answer = await client.post(url, json=accepted, headers=AUTH)
        assert answer.status_code == 202, answer.text
        await drive(app, clock)
        assert store.get_job(job_id).state is JobState.COMPLETED

        after = await client.post(url, json={"after_turn": 4, "input": "z"}, headers=AUTH)
        assert after.status_code == 202, after.text


async def test_consent_does_not_let_a_request_chain_past_a_turn_still_submitting(
    make_settings, clock, monkeypatch
):
    """accept_unknown_outcome covers an outcome the caller has seen. A request that names
    turn 2 while it is still submitting is refused before it waits, with the consent too,
    so it cannot chain after turn 2 once the request holding the lock is cancelled."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        waiters = watch_waiters(monkeypatch, app.state.poller.locks)
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"

        vendor.gate.clear()
        vendor.entered.clear()
        first = asyncio.create_task(
            client.post(url, json={"after_turn": 1, "input": "x"}, headers=keyed("a"))
        )
        await vendor.entered.wait()
        early = {"after_turn": 2, "input": "y", "accept_unknown_outcome": True}
        successor = asyncio.create_task(client.post(url, json=early, headers=keyed("b")))
        await until_waiting(waiters, successor, 1)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        vendor.gate.set()
        answer = await successor

        assert answer.status_code == 409, answer.text
        assert "turn 2 is still submitting" in answer.text
        assert vendor.continued == [first_vendor_id]
