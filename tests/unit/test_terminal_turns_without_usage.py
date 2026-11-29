"""Every finished turn counts in the savings ledger exactly once, whatever the provider.

A turn without usage is unbilled when the adapter says the vendor does not bill it,
and otherwise unconfirmed without money: the turn is counted, its amount is unknown.
"""

from __future__ import annotations

import sqlite3

from conftest import AUTH, fixture, running

from deferred_broker.pricing import UNCONFIRMED, USAGE_UNCOUNTED
from deferred_broker.providers import openai
from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, Store


class Stub:
    """A vendor whose create queues and whose every fetch returns or raises ``answer``."""

    supports_followups = True
    time_scale = 1.0

    def __init__(self, name: str, tiers: tuple[str, ...], answer) -> None:
        self.name = name
        self.tiers = tiers
        self.answer = answer

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        return TurnHandle("v1_stub", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def fetch(self, vendor_id):
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def finished(settings, clock, stub: Stub, body: dict) -> tuple[dict, dict, int]:
    """Submit, poll once, and return job detail, /savings and a second backfill count."""
    async with running(settings, providers={stub.name: stub}, clock=clock) as (client, app):
        response = await client.post("/jobs", json={"input": "hello", **body}, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        again = store.ledger_unledgered()
        report = (await client.get("/savings", headers=AUTH)).json()
    return view, report, again


def assert_one_unconfirmed_turn_without_money(report: dict) -> None:
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)
    assert row["unconfirmed_standard_cost_usd"] == "0.000000"
    assert row["unconfirmed_tier_cost_usd"] == "0.000000"


async def test_an_openai_failure_without_usage_is_counted_once_as_unconfirmed(make_settings, clock):
    status = openai.parse_response(fixture("openai/derived_get_failed.json"))
    assert (status.state, status.usage) == (JobState.FAILED, None)
    stub = Stub("openai", ("soonest", "2h", "8h"), status)
    body = {"provider": "openai", "model": "gpt-6-luna", "tier": "2h"}
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    view, report, again = await finished(settings, clock, stub, body)
    (turn,) = view["turns"]
    assert turn["state"] == "failed"
    assert (turn["usage"], turn["usage_basis"], turn["billing"]) == (
        None,
        USAGE_UNCOUNTED,
        UNCONFIRMED,
    )
    assert turn["cost"]["tier_cost_usd"] is None  # unknown, not zero
    assert again == 0
    assert_one_unconfirmed_turn_without_money(report)


async def test_a_local_polling_failure_without_usage_is_counted_once(make_settings, clock):
    stub = Stub("fake", ("2h",), ProviderError("vendor down", status_code=503))
    settings = make_settings(BROKER_POLL_MAX_FETCH_FAILURES="1")
    body = {"provider": "fake", "model": "fake-ok", "tier": "2h"}
    view, report, again = await finished(settings, clock, stub, body)
    (turn,) = view["turns"]
    assert turn["state"] == "failed" and turn["usage"] is None
    assert turn["billing"] == UNCONFIRMED
    assert again == 0
    assert_one_unconfirmed_turn_without_money(report)


async def test_a_cancelled_turn_without_usage_is_counted_once(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-ok", "input": "x", "tier": "2h"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        clock.advance(RUN_FOR / 2)
        await app.state.poller.run_once()
        cancelled = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancelled.status_code == 200, cancelled.text
        assert cancelled.json()["state"] == "cancelled"
        assert app.state.store.ledger_unledgered() == 0
        report = (await client.get("/savings", headers=AUTH)).json()
    assert_one_unconfirmed_turn_without_money(report)


def _old_database(path: str, versions: int) -> None:
    """A database at schema ``versions`` with one finished turn without usage, one
    billed turn already in the ledger, and one turn still running."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:versions], start=1):
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
    for job_id, state in (("job_failed", "failed"), ("job_done", "completed")):
        conn.execute(
            """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
               worst_case_finish, turns_expected, metadata, decision_reason, estimate)
               VALUES (?, 'google', 'gemini-4-argon', 'deferred', ?, 1.0, 2.0,
                       86401.0, 1, '{}', 't', '{}')""",
            (job_id, state),
        )
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, error,
           submitted_at, finished_at, updated_at)
           VALUES ('job_failed', 1, 'v1_old', 'failed', 24, 'x', 1.0, 2.0, 2.0)"""
    )
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, usage,
           submitted_at, finished_at, updated_at, ledgered)
           VALUES ('job_done', 1, 'v1_done', 'completed', 24,
                   '{"input_tokens": 10, "output_tokens": 5}', 1.0, 2.0, 2.0, 1)"""
    )
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours,
           submitted_at, updated_at)
           VALUES ('job_done', 2, 'v1_run', 'in_progress', 24, 3.0, 3.0)"""
    )
    conn.execute(
        """INSERT INTO savings_ledger (day, provider, tier, model, jobs, turns,
           input_tokens, output_tokens, standard_usd, actual_usd)
           VALUES ('1970-01-01', 'google', 'deferred', 'gemini-4-argon', 1, 1, 10, 5,
                   '0.000070', '0.000035')"""
    )
    conn.close()


def test_the_startup_backfill_leaves_old_finished_turns_without_usage_uncounted(tmp_path):
    # Version 4 is the 1.2.0 schema and version 7 the schema of the first 1.3.0 build.
    for versions in (4, 7):
        path = str(tmp_path / f"schema{versions}.sqlite")
        _old_database(path, versions)
        for _ in range(2):  # the second start counts nothing again
            store = Store(path)
            try:
                assert store.schema_version() == len(MIGRATIONS)
                assert store.ledger_unledgered() == 0
                (entry,) = store.ledger_entries()
                # The frozen billed row is unchanged; the failed turn from before 1.3
                # is marked ledgered without being counted, as 1.2 left it; the
                # running turn is not counted.
                assert (entry.jobs, entry.turns, entry.input_tokens) == (1, 1, 10)
                assert (str(entry.standard_usd), str(entry.actual_usd)) == (
                    "0.000070",
                    "0.000035",
                )
                assert (entry.unconfirmed_turns, entry.unbilled_turns) == (0, 0)
                assert entry.unknown_amount_turns == 0
                assert entry.unconfirmed_standard_usd == entry.unconfirmed_actual_usd == 0
                (ledgered,) = store._conn.execute(
                    "SELECT ledgered FROM turns WHERE vendor_id = 'v1_old'"
                ).fetchone()
                assert ledgered == 1
            finally:
                store.close()
