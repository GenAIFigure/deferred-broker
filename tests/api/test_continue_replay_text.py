"""A replayed key answers with how its turn ended and one instruction for the job now.

The stored record of a failed follow-up says what happened to it. How to continue is
not part of that record: it depends on later attempts, so a replay derives it from the
job as it is and gives it once. Before, the replay quoted the stored record, which held
the instruction that was right when the attempt failed, ahead of the current one.
"""

from __future__ import annotations

import asyncio

import pytest
from conftest import AUTH, running

from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState


class Vendor(FakeProvider):
    """Follow-up creates wait on a gate and raise ``error`` when it is set."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.entered = asyncio.Event()
        self.error: ProviderError | None = None

    async def continue_(self, previous_vendor_id, request):
        self.entered.set()
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        return await super().continue_(previous_vendor_id, request)


async def drive(app, clock) -> None:
    for _ in range(int(6 * RUN_FOR / 30)):
        clock.advance(30)
        await app.state.poller.run_once()


async def completed_job(client, app, clock) -> str:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
    await drive(app, clock)
    assert app.state.store.get_job(job_id).state is JobState.COMPLETED
    return job_id


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


async def cancel_during_create(vendor: Vendor, call) -> None:
    vendor.gate.clear()
    vendor.entered.clear()
    task = asyncio.create_task(call)
    entered = asyncio.create_task(vendor.entered.wait())
    await asyncio.wait({task, entered}, return_when=asyncio.FIRST_COMPLETED)
    if task.done():
        entered.cancel()
        pytest.fail(f"answered before the vendor create: {task.result().text}")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    vendor.gate.set()


async def test_a_refused_turn_replayed_after_an_unknown_attempt(make_settings, clock):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        refused_body = {"after_turn": 1, "input": "x"}
        vendor.error = ProviderError("HTTP 400: invalid input", status_code=400)
        assert (await client.post(url, json=refused_body, headers=keyed("a"))).status_code == 422
        vendor.error = None
        await cancel_during_create(
            vendor, client.post(url, json={"after_turn": 2, "input": "y"}, headers=keyed("b"))
        )

        replay = await client.post(url, json=refused_body, headers=keyed("a"))
        assert replay.status_code == 409, replay.text
        assert replay.json()["detail"] == (
            "the continuation with this Idempotency-Key is turn 2, which the vendor refused, "
            "so it started nothing (vendor answer: HTTP 400: invalid input); nothing was "
            "sent again. To continue, send after_turn 3 with a new Idempotency-Key and "
            "accept_unknown_outcome true (turn 3 has an unknown create outcome)"
        )


async def test_an_unknown_turn_replayed_after_a_newer_accepted_turn(make_settings, clock):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        unknown_body = {"after_turn": 1, "input": "x"}
        await cancel_during_create(vendor, client.post(url, json=unknown_body, headers=keyed("a")))
        accepted = {"after_turn": 2, "input": "y", "accept_unknown_outcome": True}
        assert (await client.post(url, json=accepted, headers=keyed("b"))).status_code == 202
        await drive(app, clock)

        replay = await client.post(url, json=unknown_body, headers=keyed("a"))
        assert replay.status_code == 409, replay.text
        assert replay.json()["detail"] == (
            "the continuation with this Idempotency-Key is turn 2, which ended failed without "
            "a vendor id the broker could record; the vendor may have started and billed it "
            "(the request was cancelled before the vendor answered the create); nothing was "
            "sent again. To continue, send after_turn 3 with a new Idempotency-Key"
        )


async def test_the_stored_record_of_a_failed_follow_up_holds_no_instruction(make_settings, clock):
    """What the job and its turn keep says what happened; only an answer, built from the
    job as it is, says what to send next."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store = app.state.store
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        vendor.error = ProviderError("HTTP 400: invalid input", status_code=400)
        refused = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        assert refused.status_code == 422
        assert refused.json()["detail"].endswith("; to continue, send after_turn 2")
        vendor.error = ProviderError("create outcome unknown (timeout)", outcome_unknown=True)
        unknown = await client.post(url, json={"after_turn": 2, "input": "x"}, headers=AUTH)
        assert unknown.status_code == 502
        await cancel_during_create(
            vendor,
            client.post(
                url,
                json={"after_turn": 3, "input": "x", "accept_unknown_outcome": True},
                headers=AUTH,
            ),
        )
        for turn in store.turns_for_job(job_id)[1:]:
            assert "to continue" not in turn.error and "after_turn" not in turn.error
        assert "after_turn" not in store.get_job(job_id).last_error
