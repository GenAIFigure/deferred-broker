"""A turn that the startup recovery fails (a create a stop interrupted) is in the savings
ledger from that start on, as an unconfirmed turn of unknown amount, not only after a
later restart."""

from __future__ import annotations

import dataclasses

from conftest import AUTH, running

from deferred_broker.pricing import USAGE_UNCOUNTED
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState

BODY = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}


async def unconfirmed(client) -> list[dict]:
    return (await client.get("/savings", headers=AUTH)).json()["unconfirmed"]


async def test_a_create_lost_to_a_stop_is_ledgered_in_the_next_start(make_settings, clock):
    settings = make_settings()
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, app):
        store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        # As a stop during the vendor create leaves them: job and turn in submitting.
        lost = dataclasses.replace(
            store.get_job(job_id), id="job_lost", idempotency_key=None, state=JobState.SUBMITTING
        )
        with store.transaction():
            store.insert_job(lost)
            store.insert_turn(
                "job_lost", 1, 0.0, clock(), state=JobState.SUBMITTING, max_output_tokens=256
            )
        assert await unconfirmed(client) == []

    clock.advance(60)
    async with running(settings, providers=providers, clock=clock) as (client, app):
        row = app.state.store._conn.execute(
            "SELECT state, usage_basis, ledgered FROM turns WHERE job_id = 'job_lost'"
        ).fetchone()
        assert tuple(row) == ("failed", USAGE_UNCOUNTED, 1)
        assert await unconfirmed(client) == [
            {
                "provider": "fake",
                "tier": "soonest",
                "unconfirmed_turns": 1,
                "unknown_amount_turns": 1,
                "unbilled_turns": 0,
                "partial_estimate_standard_usd": "0.000000",
                "partial_estimate_requested_tier_usd": "0.000000",
            }
        ]
        view = (await client.get("/jobs/job_lost", headers=AUTH)).json()
        assert view["state"] == "failed"
        assert view["turns"][0]["billing"] == "unconfirmed"


async def test_a_lost_follow_up_create_is_ledgered_in_the_next_start(make_settings, clock):
    settings = make_settings()
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, app):
        store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        store.insert_turn(job_id, 2, 0.0, clock(), state=JobState.SUBMITTING, max_output_tokens=256)

    clock.advance(60)
    async with running(settings, providers=providers, clock=clock) as (client, app):
        turn = app.state.store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.usage_basis) == (2, JobState.FAILED, USAGE_UNCOUNTED)
        ledgered = app.state.store._conn.execute(
            "SELECT ledgered FROM turns WHERE id = ?", (turn.id,)
        ).fetchone()[0]
        assert ledgered == 1
        (group,) = await unconfirmed(client)
        assert (group["unconfirmed_turns"], group["unknown_amount_turns"]) == (1, 1)
