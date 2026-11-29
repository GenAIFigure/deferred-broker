"""F16: vendor tier and usage provenance decide what the savings ledger confirms."""

from __future__ import annotations

import sqlite3
from decimal import Decimal

from conftest import AUTH, fixture, running

from deferred_broker.api import _savings_totals
from deferred_broker.pricing import (
    CONFIRMED,
    LEGACY,
    UNBILLED,
    UNCONFIRMED,
    USAGE_FINAL,
    USAGE_INTERIM,
    USAGE_PARTIAL,
    USAGE_UNBILLED,
    billing_class,
)
from deferred_broker.providers import google, openai
from deferred_broker.providers.base import ProviderError, TurnStatus, Usage
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, Store

USAGE = Usage(input_tokens=1000, cached_input_tokens=200, output_tokens=500)


class Scripted(FakeProvider):
    """Fake create; each fetch returns (or raises) the next scripted answer."""

    def __init__(self, clock, answers: list[TurnStatus | Exception]) -> None:
        super().__init__(speed=1, clock=clock)
        self.answers = list(answers)

    async def fetch(self, vendor_id: str) -> TurnStatus:
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer


async def _run(client, app, clock, tier: str = "2h") -> dict:
    body = {"provider": "fake", "model": "fake-ok", "input": "hello", "tier": tier}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    job_id = response.json()["id"]
    for _ in range(20):
        clock.advance(10_000)
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        if view["state"] not in ("queued", "in_progress"):
            return view
    raise AssertionError("job did not finish")


# Classification


def test_billing_class_rules():
    assert billing_class("openai", "2h", USAGE_FINAL, "default") == CONFIRMED
    assert billing_class("openai", "8h", USAGE_FINAL, "flex") == UNCONFIRMED
    assert billing_class("openai", "2h", USAGE_FINAL, None) == UNCONFIRMED
    assert billing_class("openai", "2h", USAGE_INTERIM, "default") == UNCONFIRMED
    assert billing_class("google", "deferred", USAGE_FINAL, "deferred") == CONFIRMED
    assert billing_class("google", "deferred", USAGE_PARTIAL, "deferred") == UNCONFIRMED
    assert billing_class("google", "deferred", USAGE_UNBILLED, "deferred") == UNBILLED
    # No documented response value for Google Standard: never confirmed.
    assert billing_class("google", "standard", USAGE_FINAL, "standard") == UNCONFIRMED
    assert billing_class("fake", "2h", USAGE_FINAL, "2h") == CONFIRMED
    assert billing_class("fake", "2h", None, None) == LEGACY


# Adapters


def test_openai_adapter_keeps_the_returned_service_tier():
    data = {**fixture("openai/get_completed.json"), "service_tier": "flex"}
    assert openai.parse_response(data).vendor_tier == "flex"
    assert openai.parse_response(fixture("openai/get_completed.json")).vendor_tier is None


def test_google_adapter_keeps_the_tier_and_tells_unbilled_failures_apart():
    completed = google.parse_interaction(fixture("google/get_completed.json"))
    assert completed.vendor_tier == "deferred"
    assert completed.usage_basis is None
    failed = google.parse_interaction(fixture("google/derived_get_failed_error.json"))
    assert failed.state is JobState.FAILED
    assert failed.usage_basis == USAGE_UNBILLED
    worked = {
        **fixture("google/derived_get_failed_error.json"),
        "steps": fixture("google/get_completed.json")["steps"],
        "usage": {"total_input_tokens": 27, "total_output_tokens": 41},
    }
    partial = google.parse_interaction(worked)
    assert partial.usage_basis == USAGE_PARTIAL


# Poller and ledger


async def test_interim_usage_then_local_poll_failure_is_unconfirmed(make_settings, clock):
    # Before the fix the turn was ledgered as a confirmed billed turn with savings.
    vendor = Scripted(
        clock,
        [
            TurnStatus(JobState.IN_PROGRESS, "in_progress", usage=USAGE, vendor_tier="2h"),
            ProviderError("vendor down", status_code=503),
        ],
    )
    settings = make_settings(BROKER_POLL_MAX_FETCH_FAILURES="1")
    async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
        view = await _run(client, app, clock)
        assert view["state"] == "failed"
        (turn,) = view["turns"]
        assert turn["usage"]["input_tokens"] == 1000
        assert turn["usage_basis"] == USAGE_INTERIM
        assert turn["billing"] == UNCONFIRMED
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["totals"] == []
        (row,) = report["unconfirmed"]
        assert (row["provider"], row["tier"], row["unconfirmed_turns"]) == ("fake", "2h", 1)
        assert row["unbilled_turns"] == 0
        assert row["unconfirmed_standard_cost_usd"] == "0.002820"


async def test_vendor_tier_other_than_requested_is_unconfirmed(make_settings, clock, tmp_path):
    for served in ("standard", None):
        vendor = Scripted(
            clock,
            [TurnStatus(JobState.COMPLETED, "completed", "out", usage=USAGE, vendor_tier=served)],
        )
        settings = make_settings(BROKER_DB_PATH=str(tmp_path / f"{served}.sqlite"))
        async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
            view = await _run(client, app, clock)
            (turn,) = view["turns"]
            assert turn["vendor_tier"] == served
            assert turn["usage_basis"] == USAGE_FINAL
            assert turn["billing"] == UNCONFIRMED
            report = (await client.get("/savings", headers=AUTH)).json()
            assert report["totals"] == []
            assert report["unconfirmed"][0]["unconfirmed_turns"] == 1


async def test_unbilled_failure_counts_no_money(make_settings, clock):
    vendor = Scripted(
        clock,
        [
            TurnStatus(
                JobState.FAILED,
                "failed",
                usage=USAGE,
                error="x",
                vendor_tier="deferred",
                usage_basis=USAGE_UNBILLED,
            )
        ],
    )
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        view = await _run(client, app, clock, tier="deferred")
        assert view["turns"][0]["billing"] == UNBILLED
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["totals"] == []
        (row,) = report["unconfirmed"]
        assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (0, 1)
        assert row["unconfirmed_standard_cost_usd"] == "0.000000"


async def test_terminal_usage_at_the_requested_tier_is_confirmed(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        view = await _run(client, app, clock)
        (turn,) = view["turns"]
        assert (turn["vendor_tier"], turn["usage_basis"], turn["billing"]) == (
            "2h",
            USAGE_FINAL,
            CONFIRMED,
        )
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["unconfirmed"] == []
        (row,) = report["totals"]
        # Shape of a totals row unchanged from 1.2.
        assert set(row) == {
            "provider",
            "tier",
            "jobs",
            "turns",
            "unpriced_turns",
            "tokens",
            "standard_cost_usd",
            "actual_cost_usd",
            "savings_usd",
        }
        assert (row["turns"], row["jobs"]) == (1, 1)


# Migration 6


def _v12_database(path: str) -> None:
    """Schema version 4 (1.2.0) with one ledgered turn and one turn still running."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:4], start=1):
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
    for job_id, state in (("job_done", "completed"), ("job_running", "in_progress")):
        conn.execute(
            """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
               worst_case_finish, turns_expected, metadata, decision_reason, estimate,
               ledger_counted)
               VALUES (?, 'fake', 'fake-ok', '2h', ?, 1.0, 2.0, 7201.0, 1, '{}', 't', '{}', ?)""",
            (job_id, state, 1 if state == "completed" else 0),
        )
    usage = '{"input_tokens": 1000, "cached_input_tokens": 200, "output_tokens": 500}'
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, usage,
           submitted_at, finished_at, updated_at, ledgered)
           VALUES ('job_done', 1, 'fake:fake-ok:2h:first:1000:aa', 'completed', 2, ?,
                   1.0, 1800000000.0, 1800000000.0, 1)""",
        (usage,),
    )
    conn.execute(
        """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, usage,
           submitted_at, next_poll_at, updated_at)
           VALUES ('job_running', 1, 'fake:fake-ok:2h:first:1000:bb', 'in_progress', 2, ?,
                   1.0, 1.0, 1.0)""",
        (usage,),
    )
    # The ledger row 1.2 wrote for job_done, with deliberately odd frozen amounts.
    conn.execute(
        """INSERT INTO savings_ledger (day, provider, tier, model, jobs, turns,
           unpriced_turns, input_tokens, cached_input_tokens, output_tokens,
           thinking_tokens, tool_use_tokens, standard_usd, actual_usd)
           VALUES ('2027-01-15', 'fake', '2h', 'fake-ok', 1, 1, 0, 1000, 200, 500, 0, 0,
                   '0.123456', '0.100000')"""
    )
    conn.close()


def test_migration_6_keeps_frozen_ledger_rows(tmp_path):
    path = str(tmp_path / "v12.sqlite")
    _v12_database(path)
    store = Store(path)
    assert store.schema_version() == len(MIGRATIONS)
    (entry,) = store.ledger_entries()
    assert (entry.turns, entry.jobs) == (1, 1)
    assert entry.standard_usd == Decimal("0.123456")
    assert entry.actual_usd == Decimal("0.100000")
    assert (entry.unconfirmed_turns, entry.unbilled_turns) == (0, 0)
    assert entry.unconfirmed_standard_usd == entry.unconfirmed_actual_usd == 0
    (done,) = store.turns_for_job("job_done")
    assert (done.usage_basis, done.vendor_tier, done.refusal) == (None, None, None)
    (row,) = _savings_totals(store, None)
    assert (row["standard_cost_usd"], row["actual_cost_usd"]) == ("0.123456", "0.100000")
    store.close()
    # Opening again changes nothing.
    again = Store(path)
    assert again.ledger_entries() == [entry]
    again.close()


async def test_pre_13_running_turn_that_fails_locally_is_unconfirmed(
    make_settings, clock, tmp_path
):
    path = str(tmp_path / "v12-running.sqlite")
    _v12_database(path)
    vendor = Scripted(clock, [ProviderError("vendor down", status_code=503)])
    settings = make_settings(BROKER_DB_PATH=path, BROKER_POLL_MAX_FETCH_FAILURES="1")
    async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
        await app.state.poller.run_once()
        view = (await client.get("/jobs/job_running", headers=AUTH)).json()
        assert view["state"] == "failed"
        assert view["turns"][0]["usage_basis"] == USAGE_INTERIM
        report = (await client.get("/savings", headers=AUTH)).json()
        (totals,) = report["totals"]
        assert totals["turns"] == 1  # only the frozen 1.2 row
        assert report["unconfirmed"][0]["unconfirmed_turns"] == 1
