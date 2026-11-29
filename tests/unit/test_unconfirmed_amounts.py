"""Turns kept out of the savings totals.

Turns finished before 1.3 without token counts (a 1.2 vendor refusal, for example)
stay out of the ledger, as 1.2 left them; turns finished under 1.3 without token
counts are unconfirmed turns of unknown amount. Each unconfirmed group says how many of
its turns have no known amount, so its money reads as a sum of known amounts.
"""

from __future__ import annotations

import sqlite3
from decimal import Decimal
from pathlib import Path

from conftest import AUTH, Clock, running

from deferred_broker.api import _sum_unconfirmed
from deferred_broker.pricing import LEGACY, LEGACY_NOT_COUNTED, USAGE_INTERIM
from deferred_broker.providers.base import Usage
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, Job, Store

NOW = 1_800_000_000.0
DAY = "2027-01-15"  # utc_day(NOW)
TOTALS_BEFORE = {"jobs": 1, "turns": 1, "standard_cost_usd": "0.000070"}


def schema_four(path: Path) -> None:
    """A 1.2.0 database (schema 4) as 1.2 wrote it: a billed turn in the ledger, a vendor
    refusal without usage that 1.2 left out of the ledger, and a turn still running."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:4], start=1):
        conn.execute("BEGIN")
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
        conn.execute("COMMIT")
    jobs = (
        ("job_billed", "fake-ok", "completed", 1),
        ("job_refused", "fake-ok", "failed", 0),
        ("job_running", "fake-fail", "in_progress", 0),
    )
    for job_id, model, state, counted in jobs:
        conn.execute(
            """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
               worst_case_finish, turns_expected, max_output_tokens, metadata,
               decision_reason, estimate, ledger_counted)
               VALUES (?, 'fake', ?, 'soonest', ?, ?, ?, ?, 1, 256, '{}', 'r', '{}', ?)""",
            (job_id, model, state, NOW, NOW, NOW + 3600, counted),
        )
    millis = int(NOW * 1000)
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, usage,
           submitted_at, finished_at, updated_at, max_output_tokens, ledgered)
           VALUES ('job_billed', 1, ?, 'completed', 0, ?, ?, ?, ?, 256, 1)""",
        (
            f"fake:fake-ok:soonest:first:{millis}:aa",
            '{"input_tokens": 10, "output_tokens": 5}',
            NOW,
            NOW + 10,
            NOW + 10,
        ),
    )
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, error,
           submitted_at, finished_at, updated_at, max_output_tokens)
           VALUES ('job_refused', 1, NULL, 'failed', 0, 'vendor answered 400', ?, ?, ?, 256)""",
        (NOW, NOW + 5, NOW + 5),
    )
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, submitted_at,
           next_poll_at, updated_at, max_output_tokens)
           VALUES ('job_running', 1, ?, 'in_progress', 0, ?, ?, ?, 256)""",
        (f"fake:fake-fail:soonest:first:{millis}:bb", NOW, NOW + 120, NOW + 120),
    )
    conn.execute(
        """INSERT INTO savings_ledger (day, provider, tier, model, jobs, turns,
           input_tokens, output_tokens, standard_usd, actual_usd)
           VALUES (?, 'fake', 'soonest', 'fake-ok', 1, 1, 10, 5, '0.000070', '0.000070')""",
        (DAY,),
    )
    conn.close()


async def savings(client) -> dict:
    return (await client.get("/savings", headers=AUTH)).json()


def totals_of(report: dict) -> dict:
    (group,) = report["totals"]
    return {k: group[k] for k in TOTALS_BEFORE}


async def test_turns_from_1_2_without_usage_are_counted_as_1_2_counted_them(
    make_settings, tmp_path
):
    path = tmp_path / "broker.db"
    schema_four(path)
    clock = Clock(NOW + 600)
    settings = make_settings(BROKER_DB_PATH=str(path))
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, app):
        store = app.state.store
        assert store.schema_version() == len(MIGRATIONS)
        report = await savings(client)
        assert totals_of(report) == TOTALS_BEFORE
        # The 1.2 refusal is left out, as 1.2 left it, and marked so it is never
        # picked up again.
        assert report["unconfirmed"] == []
        ledgered = store._conn.execute(
            "SELECT ledgered FROM turns WHERE job_id = 'job_refused'"
        ).fetchone()[0]
        assert ledgered == 1
        turn = (await client.get("/jobs/job_refused", headers=AUTH)).json()["turns"][0]
        assert turn["billing"] == LEGACY
        assert turn["cost"]["note"] == LEGACY_NOT_COUNTED
        assert turn["cost"]["standard_cost_usd"] is None

        # A 1.2 turn that finishes under 1.3 without token counts follows the 1.3 rule.
        await app.state.poller.run_once()
        assert store.latest_turn("job_running").state is JobState.FAILED
        report = await savings(client)
        assert totals_of(report) == TOTALS_BEFORE
        (group,) = report["unconfirmed"]
        assert (group["unconfirmed_turns"], group["unknown_amount_turns"]) == (1, 1)
        assert group["unconfirmed_standard_cost_usd"] == "0.000000"

    # A later start counts nothing again.
    async with running(settings, providers=providers, clock=clock) as (client, app):
        assert app.state.store.ledger_unledgered() == 0
        report = await savings(client)
        assert totals_of(report) == TOTALS_BEFORE
        (group,) = report["unconfirmed"]
        assert (group["unconfirmed_turns"], group["unknown_amount_turns"]) == (1, 1)


def _job(job_id: str, model: str) -> Job:
    return Job(
        id=job_id,
        provider="fake",
        model=model,
        tier="soonest",
        state=JobState.QUEUED,
        created_at=NOW,
        updated_at=NOW,
        deadline=None,
        worst_case_finish=NOW + 3600,
        turns_expected=1,
        max_output_tokens=256,
        instructions=None,
        webhook_url=None,
        metadata={},
        decision_reason="r",
        estimate={},
        continuation_id=None,
        last_error=None,
        idempotency_key=None,
        tools=None,
        vendor_options=None,
    )


def _finish(store: Store, job_id: str, model: str, usage: Usage | None) -> None:
    store.insert_job(_job(job_id, model))
    turn = store.insert_turn(job_id, 1, 0.0, NOW)
    store.update_turn(turn.id, vendor_id=f"v_{job_id}", state=JobState.IN_PROGRESS)
    store.update_turn(
        turn.id,
        state=JobState.FAILED,
        usage=usage,
        usage_basis=USAGE_INTERIM if usage is not None else None,
        finished_at=NOW + 10,
        updated_at=NOW + 10,
    )


def test_each_unconfirmed_group_counts_its_turns_of_unknown_amount(tmp_path):
    store = Store(str(tmp_path / "broker.db"))
    try:
        usage = Usage(input_tokens=1000, output_tokens=500)
        _finish(store, "job_interim", "fake-ok", usage)  # interim usage, priced
        _finish(store, "job_no_counts", "fake-ok", None)  # token counts unknown
        _finish(store, "job_no_price", "fake-unpriced-model", usage)  # no price
        entries = {e.model: e for e in store.ledger_entries()}
        counts = {m: (e.unconfirmed_turns, e.unknown_amount_turns) for m, e in entries.items()}
        assert counts == {"fake-ok": (2, 1), "fake-unpriced-model": (1, 1)}
        assert all(e.turns == 0 for e in entries.values())
        known = entries["fake-ok"].unconfirmed_standard_usd
        assert known > 0 and entries["fake-unpriced-model"].unconfirmed_standard_usd == 0
        (group,) = _sum_unconfirmed(list(entries.values()))
        assert (group["unconfirmed_turns"], group["unknown_amount_turns"]) == (3, 2)
        # The money sums the one known amount only.
        assert Decimal(group["unconfirmed_standard_cost_usd"]) == known
    finally:
        store.close()
