"""Turns kept out of the savings totals.

Turns finished without token counts are unconfirmed turns of unknown amount. Each
unconfirmed group says how many of its turns have no known amount, so its money reads
as a sum of known amounts.
"""

from __future__ import annotations

from decimal import Decimal

from deferred_broker.api import _sum_unconfirmed
from deferred_broker.pricing import USAGE_INTERIM
from deferred_broker.providers.base import Usage
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store

NOW = 1_800_000_000.0
DAY = "2027-01-15"  # utc_day(NOW)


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
        assert Decimal(group["partial_estimate_standard_usd"]) == known
    finally:
        store.close()
