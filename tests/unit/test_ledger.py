"""Savings ledger: exactly-once entries, frozen prices, v1.1 backfill, same numbers."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict
from decimal import Decimal
from typing import Any

import pytest

from deferred_broker.api import _savings_totals
from deferred_broker.pricing import Cost, PriceTable, money
from deferred_broker.providers.base import Usage
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, Job, Store, utc_day

DAY = 86400.0
# 2026-12-30T00:00:00Z: the test days run over the 2027-01-01 price change of
# gemini-3.8-flash in prices.json.
D0 = 1_798_588_800.0
PRICES = PriceTable.load_default()


def make_job(
    job_id: str,
    provider: str = "fake",
    model: str = "fake-ok",
    tier: str = "2h",
    state: JobState = JobState.QUEUED,
    at: float = 1.0,
) -> Job:
    return Job(
        id=job_id,
        provider=provider,
        model=model,
        tier=tier,
        state=state,
        created_at=at,
        updated_at=at,
        deadline=None,
        worst_case_finish=at + 7200,
        turns_expected=1,
        max_output_tokens=100,
        instructions=None,
        webhook_url=None,
        metadata={},
        decision_reason="test",
        estimate={},
        continuation_id=None,
        last_error=None,
    )


def bill(store: Store, job_id: str, seq: int, usage: Usage | None, finished_at: float) -> int:
    turn = store.insert_turn(job_id, seq, 2.0, finished_at - 60)
    store.update_turn(turn.id, vendor_id=f"v_{job_id}_{seq}", state=JobState.IN_PROGRESS)
    store.update_turn(
        turn.id,
        state=JobState.COMPLETED,
        usage=usage,
        finished_at=finished_at,
        updated_at=finished_at,
    )
    return turn.id


def ledger_rows(store: Store) -> list[dict[str, Any]]:
    return [asdict(e) for e in store.ledger_entries()]


def reference_totals(store: Store, start: float) -> list[dict[str, Any]]:
    """The v1.1 /savings maths: price every billed turn at read time."""
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for row in store.billed_turns_since(start):
        group = groups.setdefault(
            (row.provider, row.tier),
            {
                "jobs": set(),
                "turns": 0,
                "unpriced_turns": 0,
                "tokens": dict.fromkeys(
                    ("input", "cached_input", "output", "thinking", "tool_use"), 0
                ),
                "standard": Decimal(0),
                "actual": Decimal(0),
            },
        )
        group["jobs"].add(row.job_id)
        group["turns"] += 1
        u = row.usage
        group["tokens"]["input"] += u.input_tokens
        group["tokens"]["cached_input"] += u.cached_input_tokens
        group["tokens"]["output"] += u.output_tokens
        group["tokens"]["thinking"] += u.thinking_tokens
        group["tokens"]["tool_use"] += u.tool_use_tokens
        cost = PRICES.cost(row.provider, row.model, row.tier, u, row.finished_at)
        if cost.standard_usd is None or cost.tier_usd is None:
            group["unpriced_turns"] += 1
            continue
        group["standard"] += cost.standard_usd
        group["actual"] += cost.tier_usd
    return [
        {
            "provider": p,
            "tier": t,
            "jobs": len(g["jobs"]),
            "turns": g["turns"],
            "unpriced_turns": g["unpriced_turns"],
            "tokens": g["tokens"],
            "standard_cost_usd": money(g["standard"]),
            "actual_cost_usd": money(g["actual"]),
            "savings_usd": money(g["standard"] - g["actual"]),
        }
        for (p, t), g in sorted(groups.items())
    ]


def test_billed_turn_is_ledgered_exactly_once(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job("job_1"))
    usage = Usage(input_tokens=1000, cached_input_tokens=200, output_tokens=500)
    turn_id = bill(store, "job_1", 1, usage, D0 + 100)
    # The same billed values again, other fields, and a no-op state write.
    store.update_turn(turn_id, usage=usage, finished_at=D0 + 100)
    store.update_turn(turn_id, finished_at=D0 + 100, overdue=True)
    store.update_turn(turn_id, state=JobState.COMPLETED, updated_at=D0 + 200)
    assert store.ledger_unledgered() == 0
    rows = ledger_rows(store)
    assert len(rows) == 1
    row = rows[0]
    assert (row["turns"], row["jobs"], row["input_tokens"]) == (1, 1, 1000)
    cost = PRICES.cost("fake", "fake-ok", "2h", usage, D0 + 100)
    assert row["standard_usd"] == cost.standard_usd
    assert row["actual_usd"] == cost.tier_usd


def test_a_turn_with_usage_but_not_finished_is_not_ledgered(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job("job_1"))
    turn = store.insert_turn("job_1", 1, 2.0, D0)
    store.update_turn(turn.id, vendor_id="v", state=JobState.IN_PROGRESS, usage=Usage(10, 0))
    assert ledger_rows(store) == []
    store.update_turn(turn.id, state=JobState.COMPLETED, finished_at=D0 + 5)
    assert [r["turns"] for r in ledger_rows(store)] == [1]


def test_rolled_back_turn_update_leaves_no_ledger_entry(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job("job_1"))
    turn = store.insert_turn("job_1", 1, 2.0, D0)
    store.update_turn(turn.id, vendor_id="v", state=JobState.IN_PROGRESS)
    usage = Usage(input_tokens=100, output_tokens=10)
    with pytest.raises(RuntimeError), store.transaction():
        store.update_turn(turn.id, state=JobState.COMPLETED, usage=usage, finished_at=D0 + 1)
        raise RuntimeError("stop before commit")
    got = store.get_turn(turn.id)
    assert got is not None and got.usage is None and got.finished_at is None
    assert ledger_rows(store) == []
    job = store._conn.execute("SELECT ledger_counted FROM jobs").fetchone()
    assert job[0] == 0
    # The retried write ledgers it once.
    store.update_turn(turn.id, state=JobState.COMPLETED, usage=usage, finished_at=D0 + 1)
    store.update_turn(turn.id, state=JobState.COMPLETED, usage=usage, finished_at=D0 + 1)
    assert [(r["turns"], r["jobs"]) for r in ledger_rows(store)] == [(1, 1)]


def test_illegal_transition_writes_nothing_to_the_ledger(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job("job_1"))
    turn = store.insert_turn("job_1", 1, 2.0, D0, state=JobState.SUBMITTING)
    with pytest.raises(ValueError, match="illegal"):
        store.update_turn(turn.id, state=JobState.COMPLETED, usage=Usage(1, 0), finished_at=D0)
    assert ledger_rows(store) == []


def test_a_job_counts_once_on_the_day_of_its_first_billed_turn(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job("job_1"))
    bill(store, "job_1", 1, Usage(100, 0, output_tokens=10), D0 + 10)
    bill(store, "job_1", 2, Usage(100, 0, output_tokens=10), D0 + 20)
    bill(store, "job_1", 3, Usage(100, 0, output_tokens=10), D0 + DAY + 10)
    rows = ledger_rows(store)
    assert [(r["day"], r["jobs"], r["turns"]) for r in rows] == [
        ("2026-12-30", 1, 2),
        ("2026-12-31", 0, 1),
    ]
    # Documented: a since inside the job's later day no longer counts the job itself.
    later = _savings_totals(store, utc_day(D0 + DAY))
    assert later[0]["jobs"] == 0 and later[0]["turns"] == 1


def test_unpriced_turns_count_tokens_but_no_money(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job("job_x", provider="openai", model="gpt-unknown", tier="2h"))
    bill(store, "job_x", 1, Usage(input_tokens=500, output_tokens=50), D0)
    (row,) = ledger_rows(store)
    assert (row["turns"], row["unpriced_turns"], row["input_tokens"]) == (1, 1, 500)
    assert row["standard_usd"] == 0 and row["actual_usd"] == 0


class FixedPrices:
    """A price table stand-in that prices every turn at a fixed amount."""

    def __init__(self, standard: str, tier: str) -> None:
        self.calls = 0
        self._cost = Cost(Decimal(standard), Decimal(tier))

    def cost(self, provider: str, model: str, tier: str, usage: Usage, at: float) -> Cost:
        self.calls += 1
        return self._cost

    def discounted(self, provider: str, tier: str) -> bool:
        return True


def test_ledger_costs_are_frozen_at_the_price_used_when_the_turn_finished(tmp_path):
    path = str(tmp_path / "db.sqlite")
    first = FixedPrices("0.000123456789", "0.0000001")
    store = Store(path, prices=first)  # type: ignore[arg-type]
    store.insert_job(make_job("job_1"))
    bill(store, "job_1", 1, Usage(100, 0), D0)
    store.close()
    # A later price table does not rewrite what the ledger holds.
    second = FixedPrices("9", "9")
    again = Store(path, prices=second)  # type: ignore[arg-type]
    (row,) = ledger_rows(again)
    assert row["standard_usd"] == Decimal("0.000123456789")
    assert row["actual_usd"] == Decimal("0.0000001")
    assert second.calls == 0
    text = again._conn.execute("SELECT actual_usd FROM savings_ledger").fetchone()[0]
    assert text == "0.0000001"  # fixed-point text, no exponent


def test_the_price_in_force_at_finish_is_used(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(
        make_job("job_g", provider="google", model="gemini-3.8-flash", tier="deferred")
    )
    usage = Usage(input_tokens=10_000, output_tokens=2_000, thinking_tokens=500)
    before, after = D0 + DAY + 100, D0 + 2 * DAY + 100  # 2026-12-31 and 2027-01-01
    bill(store, "job_g", 1, usage, before)
    bill(store, "job_g", 2, usage, after)
    old = PRICES.cost("google", "gemini-3.8-flash", "deferred", usage, before)
    new = PRICES.cost("google", "gemini-3.8-flash", "deferred", usage, after)
    assert old.standard_usd != new.standard_usd  # the table really changes the price
    by_day = {r["day"]: r for r in ledger_rows(store)}
    assert by_day["2026-12-31"]["standard_usd"] == old.standard_usd
    assert by_day["2027-01-01"]["standard_usd"] == new.standard_usd


def _varied(store: Store) -> list[float]:
    """Jobs over several days, providers, tiers and models; returns the day starts."""
    specs = [
        # job id, provider, model, tier, [(day, seconds into day, usage)]
        ("j_ok_2h", "fake", "fake-ok", "2h", [(0, 300, Usage(1000, 200, output_tokens=500))]),
        ("j_ok_8h", "fake", "fake-ok", "8h", [(0, 900, Usage(1000, 200, output_tokens=500))]),
        (
            "j_multi",
            "fake",
            "fake-tool",
            "8h",
            [
                (1, 100, Usage(800, output_tokens=100)),
                (1, 4000, Usage(1500, 300, output_tokens=200)),
                (1, 9000, Usage(2500, 1000, output_tokens=50)),
            ],
        ),
        (
            "j_sol",
            "openai",
            "gpt-6.2-sol",
            "2h",
            [(1, 50_000, Usage(12_345, 2_345, cache_write_30m_tokens=1000, output_tokens=6789))],
        ),
        ("j_soon", "openai", "gpt-6.2-astra", "soonest", [(2, 1, Usage(77, output_tokens=7))]),
        (
            "j_long",
            "google",
            "gemini-3.1-pro-preview",
            "deferred",
            [(2, 600, Usage(250_000, 50_000, output_tokens=8_000, thinking_tokens=3_000))],
        ),
        (
            "j_short",
            "google",
            "gemini-3.1-pro-preview",
            "deferred",
            [(2, 700, Usage(150_000, output_tokens=4_000, tool_use_tokens=900))],
        ),
        (
            "j_flash",
            "google",
            "gemini-3.8-flash",
            "deferred",
            [(1, 86_399, Usage(9_999, 111, output_tokens=333, thinking_tokens=44))],
        ),
        (
            "j_flash2",
            "google",
            "gemini-3.8-flash",
            "deferred",
            [(3, 0, Usage(9_999, 111, output_tokens=333, thinking_tokens=44))],
        ),
        ("j_unpriced", "google", "gemini-unknown", "deferred", [(3, 500, Usage(1234))]),
        ("j_std", "google", "gemini-4-neon", "standard", [(4, 10, Usage(4321, output_tokens=21))]),
    ]
    for job_id, provider, model, tier, turns in specs:
        store.insert_job(make_job(job_id, provider, model, tier))
        for seq, (day, offset, usage) in enumerate(turns, start=1):
            bill(store, job_id, seq, usage, D0 + day * DAY + offset)
    # Not billed: a failed turn without usage, and a running turn with usage.
    store.insert_job(make_job("j_fail"))
    failed = store.insert_turn("j_fail", 1, 2.0, D0)
    store.update_turn(failed.id, state=JobState.FAILED, finished_at=D0 + 3, error="x")
    store.insert_job(make_job("j_run"))
    running = store.insert_turn("j_run", 1, 2.0, D0)
    store.update_turn(running.id, vendor_id="r", state=JobState.IN_PROGRESS, usage=Usage(9, 9))
    return [D0 + d * DAY for d in range(6)]


def test_ledger_totals_equal_the_per_turn_computation_at_day_boundaries(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    boundaries = _varied(store)
    everything = _savings_totals(store, None)
    assert everything == reference_totals(store, 0.0)
    assert {r["tier"] for r in everything} == {"2h", "8h", "soonest", "deferred", "standard"}
    assert any(r["unpriced_turns"] for r in everything)
    for start in boundaries:
        assert _savings_totals(store, utc_day(start)) == reference_totals(store, start), start


def test_backfill_from_a_version_3_database(tmp_path):
    path = str(tmp_path / "v11.sqlite")
    # Build the v1.1 schema (version 3) and data with plain SQL, as v1.1 left it.
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:3], start=1):
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
    reference = Store(":memory:")  # the same data through the new code, for comparison
    rows = [
        ("j1", "fake", "fake-ok", "8h", 1, Usage(1000, 200, output_tokens=500), D0 + 5),
        ("j1", "fake", "fake-ok", "8h", 2, Usage(300, output_tokens=30), D0 + DAY + 5),
        ("j2", "openai", "gpt-6.2-sol", "2h", 1, Usage(5000, 100, output_tokens=900), D0 + 50),
        ("j3", "google", "gemini-unknown", "deferred", 1, Usage(42), D0 + 2 * DAY),
        ("j4", "fake", "fake-ok", "2h", 1, None, D0 + 7),  # failed, no usage
    ]
    for job_id, provider, model, tier, seq, usage, finished in rows:
        if seq == 1:
            conn.execute(
                """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
                   worst_case_finish, turns_expected, metadata, decision_reason, estimate)
                   VALUES (?, ?, ?, ?, 'completed', ?, ?, ?, 1, '{}', 'test', '{}')""",
                (job_id, provider, model, tier, D0, finished, D0 + 7200),
            )
            reference.insert_job(make_job(job_id, provider, model, tier))
        conn.execute(
            """INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, usage,
               submitted_at, finished_at, updated_at) VALUES (?, ?, ?, ?, 8, ?, ?, ?, ?)""",
            (
                job_id,
                seq,
                f"v{job_id}{seq}",
                "completed" if usage else "failed",
                json.dumps(asdict(usage)) if usage else None,
                D0,
                finished,
                finished,
            ),
        )
        # A turn finished before 1.3 without usage is not counted, as 1.2 left it.
        if usage is not None:
            bill(reference, job_id, seq, usage, finished)
    conn.close()

    store = Store(path)
    assert store.schema_version() == len(MIGRATIONS)
    assert ledger_rows(store) == ledger_rows(reference)
    assert _savings_totals(store, None) == reference_totals(store, 0.0)
    unledgered = store._conn.execute(
        "SELECT COUNT(*) FROM turns WHERE finished_at IS NOT NULL AND ledgered = 0"
    ).fetchone()[0]
    assert unledgered == 0
    store.close()
    # Opening again backfills nothing twice.
    again = Store(path)
    assert again.ledger_unledgered() == 0
    assert ledger_rows(again) == ledger_rows(reference)
