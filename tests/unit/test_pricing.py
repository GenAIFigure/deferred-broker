from datetime import UTC, datetime
from decimal import Decimal

from conftest import fixture

from deferred_broker.pricing import PRICE_UNKNOWN, PriceTable
from deferred_broker.providers.base import Usage
from deferred_broker.providers.openai import parse_usage
from deferred_broker.tiers import FAKE_MODELS, GOOGLE_DEFERRED_MODELS, OPENAI_WINDOW_MODELS

PRICES = PriceTable.load_default()
M = 1_000_000


def at(day: str) -> float:
    return datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()


NOV = at("2026-11-28")
DEC = at("2026-12-02")
JAN = at("2027-01-02")


def test_table_is_dated_and_complete():
    assert PRICES.version == "2026-11-28"
    for model in OPENAI_WINDOW_MODELS:
        assert PRICES.model_price("openai", model, NOV) is not None
    for model in GOOGLE_DEFERRED_MODELS:
        assert PRICES.model_price("google", model, NOV) is not None
        assert PRICES.model_price("google", model, JAN) is not None
    for model in FAKE_MODELS:
        price = PRICES.model_price("fake", model, NOV)
        assert price is not None and price.source_url.startswith("fake")


def test_openai_8h_discount_on_input_and_output():
    # 1M input tokens is over the 272K threshold: long-context rates 16 and 60.
    cost = PRICES.cost("openai", "gpt-6.2-astra", "8h", Usage(input_tokens=M, output_tokens=M), NOV)
    assert cost.standard_usd == Decimal("76")
    assert cost.tier_usd == Decimal("45.6")
    assert cost.savings_usd == Decimal("30.4")
    assert cost.savings_pct == Decimal("40")


def test_openai_soonest_has_no_savings():
    # 1M input tokens is over the 272K threshold: the long-context input rate 4.00.
    cost = PRICES.cost("openai", "gpt-6.2-sol", "soonest", Usage(input_tokens=M), NOV)
    assert cost.standard_usd == cost.tier_usd == Decimal("4")
    assert cost.savings_usd == 0


def test_openai_cached_and_cache_writes_not_discounted():
    usage = parse_usage(fixture("openai/derived_get_cached_usage.json")["usage"])
    assert usage is not None
    cost = PRICES.cost("openai", "gpt-6.2-astra", "2h", usage, NOV)
    # uncached 500 @ 8, cached 1200 @ 0.40, 30m writes 200 @ 10, 12h writes 100 @ 20,
    # output 400 @ 40
    assert cost.standard_usd == Decimal("0.02448")
    assert cost.tier_usd == Decimal("0.01848")
    assert cost.savings_usd == Decimal("0.006")


def test_missing_12h_write_price_means_unknown():
    usage = Usage(input_tokens=100, cache_write_12h_tokens=50)
    # The table has no 12-hour cache-write rate for Google models.
    cost = PRICES.cost("google", "gemini-4-neon", "deferred", usage, NOV)
    assert cost.standard_usd is None and cost.savings_usd is None
    assert cost.note == PRICE_UNKNOWN


def test_unknown_model_reports_null_savings():
    cost = PRICES.cost("openai", "gpt-5-unknown", "soonest", Usage(input_tokens=10), NOV)
    assert cost.as_dict() == {
        "standard_cost_usd": None,
        "tier_cost_usd": None,
        "savings_usd": None,
        "savings_pct": None,
        "note": PRICE_UNKNOWN,
    }


def test_google_deferred_halves_input_cached_output_and_thinking():
    usage = Usage(input_tokens=2 * M, cached_input_tokens=M, output_tokens=M, thinking_tokens=M)
    cost = PRICES.cost("google", "gemini-4-argon", "deferred", usage, NOV)
    # uncached 1M @ 2.00, cached 1M @ 0.10, output 1M @ 10, thinking 1M @ 10
    assert cost.standard_usd == Decimal("22.10")
    assert cost.tier_usd == Decimal("11.05")


def test_google_tool_use_tokens_not_discounted():
    cost = PRICES.cost("google", "gemini-4-argon", "deferred", Usage(tool_use_tokens=M), NOV)
    assert cost.standard_usd == cost.tier_usd == Decimal("2")


def test_price_in_force_at_completion_time():
    usage = Usage(input_tokens=M, output_tokens=M)
    nov = PRICES.cost("google", "gemini-4-carbon", "deferred", usage, NOV)
    dec = PRICES.cost("google", "gemini-4-carbon", "deferred", usage, DEC)
    assert nov.standard_usd == Decimal("12")
    assert dec.standard_usd == Decimal("24")
    flash_dec = PRICES.cost("google", "gemini-3.8-flash", "deferred", usage, DEC)
    flash_jan = PRICES.cost("google", "gemini-3.8-flash", "deferred", usage, JAN)
    assert flash_dec.standard_usd == Decimal("4.50")
    assert flash_jan.standard_usd == Decimal("9.00")


def test_boundary_is_inclusive_from_exclusive_until():
    boundary = at("2026-12-01")
    assert PRICES.model_price("google", "gemini-4-argon", boundary).input == Decimal("4.00")
    assert PRICES.model_price("google", "gemini-4-argon", boundary - 1).input == Decimal("2.00")


def test_long_context_threshold():
    short = PRICES.cost(
        "google",
        "gemini-3.1-pro-preview",
        "standard",
        Usage(input_tokens=200_000, output_tokens=1000),
        NOV,
    )
    long = PRICES.cost(
        "google",
        "gemini-3.1-pro-preview",
        "standard",
        Usage(input_tokens=300_000, output_tokens=1000),
        NOV,
    )
    assert short.standard_usd == Decimal("0.412")
    assert long.standard_usd == Decimal("1.218")


def test_money_rounds_only_on_output():
    cost = PRICES.cost("openai", "gpt-6-luna", "2h", Usage(input_tokens=1, output_tokens=1), NOV)
    assert cost.standard_usd == Decimal("0.0000006")
    assert cost.as_dict()["standard_cost_usd"] == "0.000001"
