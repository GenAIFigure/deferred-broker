"""A turn is ledgered exactly when it holds the charge the ledger added for it.

The turns table refuses a row where ``ledgered`` and ``ledger_billing`` disagree. A
row that breaks this anyway (written with check constraints off, or by hand) is an
integrity error: job detail shows no charge and no savings for it instead of pricing
it again, and the retention purge leaves its job in place instead of counting the turn
into the savings ledger a second time.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from conftest import AUTH, Clock, running

from deferred_broker.providers.base import TurnHandle, TurnStatus, Usage
from deferred_broker.states import JobState
from deferred_broker.store import Store

MILLION_INPUT = Usage(input_tokens=1_000_000)
MISSING_NOTE = "ledger charge missing"


class Stub:
    name = "google"
    tiers = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        return TurnHandle("v1_stub", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def fetch(self, vendor_id):
        return TurnStatus(
            JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred"
        )

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def confirmed_job(make_settings, clock) -> str:
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": Stub()}, clock=clock) as (client, app):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred"}
        response = await client.post("/jobs", json={"input": "x", **body}, headers=AUTH)
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        assert store.latest_turn(job_id).charge is not None
    return job_id


def tamper(db: Path, assignments: str) -> None:
    """Break the invariant behind the broker's back, as a restore or a hand edit could."""
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(f"UPDATE turns SET {assignments}")  # noqa: S608
        conn.commit()


def test_the_table_refuses_a_row_that_breaks_the_invariant(make_settings, tmp_path):
    db = tmp_path / "broker.db"
    Store(str(db)).close()
    with closing(sqlite3.connect(db)) as conn:
        conn.execute(
            """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
               worst_case_finish, turns_expected, metadata, decision_reason, estimate,
               tools_redacted) VALUES ('j', 'fake', 'm', '2h', 'completed', 0, 0, 0, 1, '{}',
               'r', '{}', 0)"""
        )
        insert = """INSERT INTO turns (job_id, seq, state, target_hours, submitted_at,
                    updated_at, ledgered, ledger_billing) VALUES ('j', ?, 'completed', 0, 0, 0,
                    ?, ?)"""
        conn.execute(insert, (1, 1, "confirmed"))
        conn.execute(insert, (2, 0, None))
        for seq, ledgered, billing in ((3, 1, None), (4, 0, "confirmed")):
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(insert, (seq, ledgered, billing))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE turns SET ledger_billing = NULL WHERE seq = 1")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE turns SET ledgered = 0 WHERE seq = 1")


async def test_a_ledgered_turn_without_its_charge_shows_no_charge(make_settings, tmp_path):
    clock = Clock()
    job_id = await confirmed_job(make_settings, clock)
    tamper(
        tmp_path / "broker.db",
        "ledger_billing = NULL, ledger_standard_usd = NULL, ledger_tier_usd = NULL",
    )
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": Stub()}, clock=clock) as (client, _app):
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        history = (await client.get(f"/jobs/{job_id}/turns", headers=AUTH)).json()
    for turn in (view["turns"][0], history["turns"][0]):
        # Not priced again at the current rates, and no confirmed savings.
        assert turn["billing"] is None
        assert turn["cost"]["savings_usd"] is None
        assert turn["cost"]["tier_cost_usd"] is None
        assert MISSING_NOTE in turn["cost"]["note"]
        assert turn["cost_basis"] is None


async def test_a_charge_without_the_ledgered_flag_is_not_shown_as_counted(make_settings, tmp_path):
    clock = Clock()
    job_id = await confirmed_job(make_settings, clock)
    tamper(tmp_path / "broker.db", "ledgered = 0")
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": Stub()}, clock=clock) as (client, _app):
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
    (turn,) = view["turns"]
    assert turn["billing"] is None
    assert turn["cost"]["savings_usd"] is None
    assert MISSING_NOTE in turn["cost"]["note"]


async def test_the_purge_does_not_count_a_ledgered_turn_twice(make_settings, tmp_path):
    clock = Clock()
    job_id = await confirmed_job(make_settings, clock)
    db = tmp_path / "broker.db"
    tamper(db, "ledgered = 0")
    store = Store(str(db))
    try:
        (before,) = store.ledger_entries()
        clock.advance(400 * 86400)
        assert store.purge_finished(clock(), 100) == 0
        (after,) = store.ledger_entries()
        assert (
            (after.turns, after.standard_usd)
            == (before.turns, before.standard_usd)
            == (
                1,
                before.standard_usd,
            )
        )
        # Left in place for reconciliation, not deleted with its evidence.
        assert store.get_job(job_id) is not None
    finally:
        store.close()


async def test_the_purge_leaves_a_ledgered_turn_without_its_charge(make_settings, tmp_path):
    clock = Clock()
    job_id = await confirmed_job(make_settings, clock)
    db = tmp_path / "broker.db"
    tamper(db, "ledger_billing = NULL")
    store = Store(str(db))
    try:
        clock.advance(400 * 86400)
        assert store.purge_finished(clock(), 100) == 0
        assert store.get_job(job_id) is not None
    finally:
        store.close()
