"""A continuation must chain only after a turn whose create outcome its caller could see.

A request that names a turn still in submitting, or a turn that does not exist yet, used
to wait for the job's lock. When the request holding the lock was then cancelled, the
named turn was recorded failed with an unknown outcome, and the waiter chained after it:
a second vendor create on the same predecessor, which the vendor may bill twice. Such a
request is refused before it waits. A repeat with the Idempotency-Key of the turn in
flight still waits and answers with that turn's outcome, and a caller who has seen the
failed attempt can still continue after it when it accepts the unknown outcome.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

import pytest
from conftest import AUTH, running

from deferred_broker.poller import JobLocks
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store


class Vendor(FakeProvider):
    """Follow-up creates wait on a gate and are counted with their predecessor. A cancel
    waits on its own gate and then loses the race: the turn had completed."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.entered = asyncio.Event()
        self.continued: list[str] = []
        self.cancel_gate = asyncio.Event()
        self.cancel_gate.set()
        self.cancelling = asyncio.Event()

    async def continue_(self, previous_vendor_id, request):
        self.continued.append(previous_vendor_id)
        self.entered.set()
        await self.gate.wait()
        return await super().continue_(previous_vendor_id, request)

    async def cancel(self, vendor_id):
        self.cancelling.set()
        await self.cancel_gate.wait()
        return self._completed()


@dataclass
class Waiters:
    """Counts the callers that found a job's lock held, so they wait in its queue."""

    count: int = 0
    changed: asyncio.Event = field(default_factory=asyncio.Event)


def watch_waiters(monkeypatch, locks: JobLocks) -> Waiters:
    waiters = Waiters()
    hold = locks.hold

    def watched(job_id: str):
        # Counted when the caller asks for the lock; from here to its place in the
        # lock's queue there is no await, so the count is never ahead of the queue.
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


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


async def cancelled(task: asyncio.Task) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_a_successor_waiting_behind_a_cancelled_create_starts_no_second_create(
    make_settings, clock, monkeypatch
):
    """Request A holds the lock while the vendor create of turn 2 is outstanding. Request
    B reads the job, sees turn 2 in submitting and names it. A is cancelled: turn 2 is
    recorded failed with an unknown outcome. B must not then create turn 3 on turn 1's
    vendor id, because the vendor may have accepted A's create on that same predecessor."""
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
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert (view["turns"][-1]["seq"], view["turns"][-1]["state"]) == (2, "submitting")

        successor = asyncio.create_task(
            client.post(url, json={"after_turn": 2, "input": "y"}, headers=keyed("b"))
        )
        await until_waiting(waiters, successor, 1)
        await cancelled(first)
        vendor.gate.set()
        answer = await successor

        assert answer.status_code == 409, answer.text
        assert "turn 2" in answer.text and "submitting" in answer.text
        assert vendor.continued == [first_vendor_id]
        turns = store.turns_for_job(job_id)
        assert [(t.seq, t.state) for t in turns] == [(1, JobState.COMPLETED), (2, JobState.FAILED)]
        assert turns[1].error.startswith("the outcome of turn 2 is unknown")


async def test_a_successor_naming_a_turn_not_reserved_yet_starts_no_second_create(
    make_settings, clock, monkeypatch
):
    """A cancel holds the job's lock while the vendor answers it. Request A names turn 1
    and waits; request B names turn 2, which does not exist yet, and waits behind A. The
    cancel loses the race (the turn had completed), A reserves turn 2 and is cancelled
    during its create. B must not then create turn 3 on turn 1's vendor id."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        waiters = watch_waiters(monkeypatch, app.state.poller.locks)
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"

        vendor.cancel_gate.clear()
        cancel = asyncio.create_task(client.post(f"/jobs/{job_id}/cancel", headers=AUTH))
        await vendor.cancelling.wait()
        first = asyncio.create_task(
            client.post(url, json={"after_turn": 1, "input": "x"}, headers=keyed("a"))
        )
        await until_waiting(waiters, first, 1)
        assert not first.done()
        successor = asyncio.create_task(
            client.post(url, json={"after_turn": 2, "input": "y"}, headers=keyed("b"))
        )
        await until_waiting(waiters, successor, 2)

        vendor.gate.clear()
        vendor.entered.clear()
        vendor.cancel_gate.set()
        assert (await cancel).status_code == 200
        await vendor.entered.wait()
        assert (store.latest_turn(job_id).seq, store.latest_turn(job_id).state) == (
            2,
            JobState.SUBMITTING,
        )
        await cancelled(first)
        vendor.gate.set()
        answer = await successor

        assert answer.status_code == 409, answer.text
        assert "after_turn 2" in answer.text
        assert vendor.continued == [first_vendor_id]
        assert [t.seq for t in store.turns_for_job(job_id)] == [1, 2]


async def test_a_repeat_with_the_same_key_still_waits_and_gets_the_outcome(
    make_settings, clock, monkeypatch
):
    """Same-key replay is unchanged: a repeat of request A that arrives while A's create
    is outstanding waits for the lock and then answers with turn 2's outcome. Here A is
    cancelled, so the answer says the outcome is unknown and nothing is sent again."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        waiters = watch_waiters(monkeypatch, app.state.poller.locks)
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"
        body = {"after_turn": 1, "input": "x"}

        vendor.gate.clear()
        vendor.entered.clear()
        first = asyncio.create_task(client.post(url, json=body, headers=keyed("a")))
        await vendor.entered.wait()
        repeat = asyncio.create_task(client.post(url, json=body, headers=keyed("a")))
        await until_waiting(waiters, repeat, 1)
        assert not repeat.done()
        await cancelled(first)
        vendor.gate.set()
        answer = await repeat

        assert answer.status_code == 409, answer.text
        assert "turn 2" in answer.text and "nothing was sent again" in answer.text
        assert "after_turn 2" in answer.text
        assert vendor.continued == [first_vendor_id]


async def test_a_successor_naming_a_failed_attempt_it_has_seen_is_accepted(make_settings, clock):
    """The caller's decision after an unknown outcome is kept: once turn 2 shows failed,
    a new request that names it and accepts the unknown outcome continues after it, on
    the newest turn the vendor accepted."""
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
        await cancelled(first)
        vendor.gate.set()
        assert store.latest_turn(job_id).state is JobState.FAILED

        retry = {"after_turn": 2, "input": "y", "accept_unknown_outcome": True}
        answer = await client.post(url, json=retry, headers=keyed("b"))
        assert answer.status_code == 202, answer.text
        assert answer.json()["continuation"]["seq"] == 3
        assert vendor.continued == [first_vendor_id, first_vendor_id]
