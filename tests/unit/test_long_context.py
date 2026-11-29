"""F14: OpenAI long-context rates, cache-write rates, and their effect on choice and ledger.

Rates from the Standard pricing table at https://developers.openai.com/api/docs/pricing
and the model pages (checked 2026-11-29): over 272K input tokens the whole request is
priced at the long-context rates.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from deferred_broker.pricing import USAGE_FINAL, PriceTable
from deferred_broker.providers.base import Usage
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.tiers import OPENAI_WINDOW_MODELS, TokenEstimate, choose

PRICES = PriceTable.load_default()
NOV = datetime(2026, 11, 29, tzinfo=UTC).timestamp()
THRESHOLD = 272_000

# model: (input, cached, output, 30m write, 12h write) short, then long
RATES = {
    "gpt-6.2-astra": (("8.00", "0.40", "40.00", "10.00", "20.00"),
                      ("16.00", "0.80", "60.00", "20.00", "40.00")),
    "gpt-6.2-sol": (("2.00", "0.10", "10.00", "2.50", "5.00"),
                    ("4.00", "0.20", "15.00", "5.00", "10.00")),
    "gpt-6.1-terra": (("1.00", "0.05", "5.00", "1.25", "2.50"),
                      ("2.00", "0.10", "7.50", "2.50", "5.00")),
    "gpt-6-luna": (("0.10", "0.01", "0.50", "0.125", "0.25"),
                   ("0.20", "0.02", "0.75", "0.25", "0.50")),
}  # fmt: skip


def test_reproduction_300k_uncached_input():
    # Before the fix: $2.40 (the short-context rate 8.00).
    cost = PRICES.cost("openai", "gpt-6.2-astra", "soonest", Usage(input_tokens=300_000), NOV)
    assert cost.standard_usd == Decimal("4.80")


@pytest.mark.parametrize("model", sorted(OPENAI_WINDOW_MODELS))
def test_every_window_model_has_all_rates(model):
    price = PRICES.model_price("openai", model, NOV)
    assert price is not None
    short, long = RATES[model]
    assert price.long_context_threshold == THRESHOLD
    got_short = (
        price.input,
        price.cached_input,
        price.output,
        price.cache_write_30m,
        price.cache_write_12h,
    )
    got_long = (
        price.long_context_input,
        price.long_context_cached_input,
        price.long_context_output,
        price.long_context_cache_write_30m,
        price.long_context_cache_write_12h,
    )
    assert got_short == tuple(Decimal(r) for r in short)
    assert got_long == tuple(Decimal(r) for r in long)
    assert price.checked_on == "2026-11-29"


@pytest.mark.parametrize("model", sorted(OPENAI_WINDOW_MODELS))
def test_both_sides_of_the_threshold(model):
    short, long = RATES[model]
    usage = dict(
        cached_input_tokens=100_000,
        cache_write_30m_tokens=20_000,
        cache_write_12h_tokens=10_000,
        output_tokens=50_000,
    )

    def expected(rates: tuple[str, ...], total: int) -> Decimal:
        i, c, o, w30, w12 = (Decimal(r) for r in rates)
        uncached = total - 130_000
        mtok = Decimal(1_000_000)
        return (uncached * i + 100_000 * c + 50_000 * o + 20_000 * w30 + 10_000 * w12) / mtok

    at = PRICES.cost("openai", model, "soonest", Usage(input_tokens=THRESHOLD, **usage), NOV)
    over = PRICES.cost("openai", model, "soonest", Usage(input_tokens=THRESHOLD + 1, **usage), NOV)
    assert at.standard_usd == expected(short, THRESHOLD)
    assert over.standard_usd == expected(long, THRESHOLD + 1)


def test_window_discount_applies_to_long_context_rates():
    usage = Usage(input_tokens=300_000, cached_input_tokens=100_000, output_tokens=10_000)
    cost = PRICES.cost("openai", "gpt-6.2-astra", "8h", usage, NOV)
    # input 200k @ 16, cached 100k @ 0.80, output 10k @ 60
    assert cost.standard_usd == Decimal("3.2") + Decimal("0.08") + Decimal("0.6")
    # 40% off input and output; cached input is not discounted (applies_to).
    assert cost.tier_usd == Decimal("3.2") * Decimal("0.6") + Decimal("0.08") + Decimal(
        "0.6"
    ) * Decimal("0.6")


def test_terra_and_luna_12h_cache_writes_are_priced():
    usage = Usage(input_tokens=100, cache_write_12h_tokens=1_000_000)
    terra = PRICES.cost("openai", "gpt-6.1-terra", "8h", usage, NOV)
    luna = PRICES.cost("openai", "gpt-6-luna", "8h", usage, NOV)
    assert terra.standard_usd == Decimal("2.50")
    assert luna.standard_usd == Decimal("0.25")


def _auto(input_tokens: int):
    estimate = TokenEstimate(input_tokens=input_tokens, output_tokens=1000, turns=1, method="t")
    return choose(
        models={"openai": "gpt-6.2-sol", "google": "gemini-4-neon"},
        prices=PRICES,
        turns_expected=1,
        estimate=estimate,
        now=NOV,
        deadline=NOV + 48 * 3600,
        explicit_tier=None,
    )


def test_auto_choice_on_both_sides_of_the_threshold():
    # At 272K, OpenAI 8h: 2.00 * 0.272 * 0.6 + 10 * 0.001 * 0.6 = 0.3324
    # beats Google Deferred: 3.00 * 0.272 * 0.5 + 15 * 0.001 * 0.5 = 0.4155.
    below = _auto(THRESHOLD)
    assert below.tier.key == "openai/8h"
    assert below.cost.tier_usd == Decimal("0.3324")
    # Over 272K the long-context rates (4.00, 15.00) make OpenAI dearer:
    # 4.00 * 0.3 * 0.6 + 15 * 0.001 * 0.6 = 0.729 against 0.4575. Before the fix the
    # short rates gave OpenAI 0.366 and it won.
    above = _auto(300_000)
    assert above.tier.key == "google/deferred"
    assert above.cost.tier_usd == Decimal("0.4575")


def test_frozen_ledger_uses_long_context_rates(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(
        Job(
            id="job_lc",
            provider="openai",
            model="gpt-6.2-astra",
            tier="2h",
            state=JobState.QUEUED,
            created_at=NOV,
            updated_at=NOV,
            deadline=None,
            worst_case_finish=NOV + 7200,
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
    )
    turn = store.insert_turn("job_lc", 1, 2.0, NOV)
    store.update_turn(turn.id, vendor_id="resp_lc", state=JobState.IN_PROGRESS)
    store.update_turn(
        turn.id,
        state=JobState.COMPLETED,
        usage=Usage(input_tokens=300_000),
        usage_basis=USAGE_FINAL,
        vendor_tier="default",
        finished_at=NOV + 60,
    )
    (entry,) = store.ledger_entries()
    assert entry.standard_usd == Decimal("4.80")
    assert entry.actual_usd == Decimal("4.80") * Decimal("0.7")
