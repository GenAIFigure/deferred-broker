"""A replayed key describes its own turn and gives the next step the job needs now.

A repeat of a /continue whose turn ended without a vendor id answers 409 and sends
nothing again. Its advice on how to continue must follow from the job as it is now:
whether a turn after the newest accepted one still has an unknown create outcome, not
whether the replayed turn had one. Following the advice exactly must work.
"""

from __future__ import annotations

import asyncio

import pytest
from conftest import AUTH, running

from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store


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


async def cancel_during_create(vendor: Vendor, call) -> None:
    vendor.gate.clear()
    vendor.entered.clear()
    task = asyncio.create_task(call)
    await vendor.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    vendor.gate.set()


def advice(detail: str) -> str:
    """The next-step part of a replay answer, after the replayed turn's description."""
    return detail.split("nothing was sent again.", 1)[1]


async def test_a_refused_key_replayed_after_an_unknown_attempt_asks_for_consent(
    make_settings, clock
):
    """Turn 2 was refused; turn 3, sent later, has an unknown outcome. A replay of turn
    2's key must say that continuing needs accept_unknown_outcome, because of turn 3."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        refused_body = {"after_turn": 1, "input": "x"}
        vendor.error = ProviderError("HTTP 400: invalid input", status_code=400)
        assert (await client.post(url, json=refused_body, headers=keyed("a"))).status_code == 422
        vendor.error = None
        await cancel_during_create(
            vendor, client.post(url, json={"after_turn": 2, "input": "y"}, headers=keyed("b"))
        )
        assert store.latest_turn(job_id).seq == 3

        replay = await client.post(url, json=refused_body, headers=keyed("a"))
        assert replay.status_code == 409, replay.text
        detail = replay.json()["detail"]
        assert "is turn 2, which the vendor refused, so it started nothing" in detail
        step = advice(detail)
        assert "after_turn 3 with a new Idempotency-Key and accept_unknown_outcome true" in step
        assert "turn 3" in step

        plain = await client.post(url, json={"after_turn": 3, "input": "z"}, headers=keyed("c"))
        assert plain.status_code == 409, plain.text
        followed = {"after_turn": 3, "input": "z", "accept_unknown_outcome": True}
        answer = await client.post(url, json=followed, headers=keyed("d"))
        assert answer.status_code == 202, answer.text


async def test_an_unknown_key_replayed_after_a_newer_accepted_turn_needs_no_consent(
    make_settings, clock
):
    """Turn 2 has an unknown outcome; turn 3 was then sent with consent and accepted. A
    continuation now chains on turn 3 and skips nothing, so a replay of turn 2's key
    must not ask for accept_unknown_outcome."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        unknown_body = {"after_turn": 1, "input": "x"}
        await cancel_during_create(vendor, client.post(url, json=unknown_body, headers=keyed("a")))
        accepted = {"after_turn": 2, "input": "y", "accept_unknown_outcome": True}
        assert (await client.post(url, json=accepted, headers=keyed("b"))).status_code == 202
        await drive(app, clock)
        assert store.get_job(job_id).state is JobState.COMPLETED

        replay = await client.post(url, json=unknown_body, headers=keyed("a"))
        assert replay.status_code == 409, replay.text
        detail = replay.json()["detail"]
        assert "is turn 2, which ended failed without a vendor id" in detail
        step = advice(detail)
        assert "after_turn 3 with a new Idempotency-Key" in step
        assert "accept_unknown_outcome" not in step

        followed = {"after_turn": 3, "input": "z"}
        answer = await client.post(url, json=followed, headers=keyed("c"))
        assert answer.status_code == 202, answer.text
