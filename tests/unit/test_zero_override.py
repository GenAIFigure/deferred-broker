"""A long-context rate of "0" is a price; only a missing (null) rate falls back."""

from __future__ import annotations

import copy
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from deferred_broker import price_file
from deferred_broker.pricing import PriceTable
from deferred_broker.providers.base import Usage

NOV = datetime(2026, 11, 29, tzinfo=UTC).timestamp()
M = 1_000_000
MODEL = "gemini-3.1-pro-preview"
LONG_KEYS = (
    "long_context_input_usd_per_mtok",
    "long_context_cached_input_usd_per_mtok",
    "long_context_output_usd_per_mtok",
)
# A Google turn with 1M input including 200k cached, and 1M output.
USAGE = Usage(input_tokens=M, cached_input_tokens=200_000, output_tokens=M)


def _builtin_entry() -> dict[str, Any]:
    data = price_file.builtin_data()
    (entry,) = [m for m in data["models"] if m["model"] == MODEL]
    return dict(entry)


def _with_builtin(**changes: Any) -> PriceTable:
    data = copy.deepcopy(price_file.builtin_data())
    for model in data["models"]:
        if model["model"] == MODEL:
            model.update(changes)
    return PriceTable(data)


def test_zero_long_context_rates_in_the_table():
    # Before the fix: 13.64 standard, 6.82 deferred, 6.82 savings.
    table = _with_builtin(**dict.fromkeys(LONG_KEYS, "0"))
    cost = table.cost("google", MODEL, "deferred", USAGE, NOV)
    assert (cost.standard_usd, cost.tier_usd, cost.savings_usd) == (0, 0, 0)


def test_zero_long_context_rates_from_the_operator_file():
    entry = {**_builtin_entry(), **dict.fromkeys(LONG_KEYS, "0")}
    operator = price_file.parse_operator({"version": "op-1", "models": [entry]})
    table = PriceTable(price_file.builtin_data(), operator)
    cost = table.cost("google", MODEL, "deferred", USAGE, NOV)
    assert (cost.standard_usd, cost.tier_usd, cost.savings_usd) == (0, 0, 0)


def test_zero_rate_parses_as_zero_not_none():
    entry = {**_builtin_entry(), "long_context_output_usd_per_mtok": "0"}
    parsed = price_file.model_entry(entry, "test", "models[0]", "operator")
    assert parsed.price.long_context_output == Decimal(0)


def test_null_rate_still_falls_back_to_the_base_rate():
    # Only the input rate is overridden; cached and output use the base rates.
    table = _with_builtin(
        long_context_input_usd_per_mtok="0",
        long_context_cached_input_usd_per_mtok=None,
        long_context_output_usd_per_mtok=None,
    )
    cost = table.cost("google", MODEL, "standard", USAGE, NOV)
    # uncached 800k @ 0, cached 200k @ 0.20, output 1M @ 12.00
    assert cost.standard_usd == Decimal("0.04") + Decimal("12")


def test_zero_long_context_cache_write_rate():
    data = copy.deepcopy(price_file.builtin_data())
    for model in data["models"]:
        if model["model"] == "gpt-6.2-astra":
            model["long_context_cache_write_30m_usd_per_mtok"] = "0"
    table = PriceTable(data)
    usage = Usage(input_tokens=300_000, cache_write_30m_tokens=100_000)
    cost = table.cost("openai", "gpt-6.2-astra", "soonest", usage, NOV)
    # uncached 200k @ 16, 30m writes 100k @ 0
    assert cost.standard_usd == Decimal("3.2")
