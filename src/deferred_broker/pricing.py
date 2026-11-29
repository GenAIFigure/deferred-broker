"""Dated price table, turn cost and savings maths. Money is Decimal throughout."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal

from deferred_broker.providers.base import Usage

if TYPE_CHECKING:
    from deferred_broker.price_file import OperatorPrices

MTOK = Decimal(1_000_000)
MONEY_PLACES = Decimal("0.000001")
PRICE_UNKNOWN = "price unknown"
# Token classes of PriceTable.cost; tier rows name the ones their discount applies to.
TOKEN_CLASSES = ("input", "cached_input", "cache_write", "output", "thinking", "tool_use")

# Where a turn's stored usage came from (turns.usage_basis).
USAGE_FINAL = "final"  # a terminal vendor response that the vendor bills
USAGE_INTERIM = "interim"  # a nonterminal response; the turn ended without a final one
USAGE_UNBILLED = "unbilled"  # the vendor documents the outcome as not billed
# The create never left the broker (it failed before any HTTP request existed), so the
# vendor cannot have seen or billed it. Not billed like USAGE_UNBILLED, but on the
# broker's own evidence, not on a vendor rule, so it reads differently.
USAGE_NOT_SENT = "not_sent"
# Some billed work before a failure, of unknown amount. Only for a Google failure served
# at the Deferred tier with model output or call steps (the Deferred page's tool-loop rule).
USAGE_PARTIAL = "partial"
# A terminal outcome with usage whose billing the vendor does not document: OpenAI
# failed or cancelled responses (checked 2026-11-29); Google cancelled interactions,
# and Google failures whose response does not name the Deferred tier, whose no-charge
# rule for failed turns is the only failure billing rule the repository quotes.
USAGE_UNDOCUMENTED = "undocumented"
# No complete token counts: a terminal response without a usage object or without the
# input or output count, or a turn that ended without any vendor usage (a create whose
# outcome is unknown, polling given up). The counts are unknown, never zero, so the
# turn has no usage and no price, and it counts as an unconfirmed turn without money.
USAGE_UNCOUNTED = "uncounted"

# How the savings ledger counts a finished turn with usage.
CONFIRMED = "confirmed"
UNCONFIRMED = "unconfirmed"
UNBILLED = "unbilled"

# The service tier a vendor response must name for the broker tier's price to hold.
# OpenAI: the broker sends service_tier "default" (Standard) on every request, windows
# require Standard, and the response names the tier actually used, which "may be
# different" (Responses create reference, checked 2026-11-29). Google: Deferred
# responses carry service_tier "deferred" (Deferred tier page samples, checked
# 2026-11-29). Unverified: what a Google Standard response names, so google/standard
# has no entry and only a response without a vendor tier confirms it. Fake: the fake
# names its own tier.
EXPECTED_VENDOR_TIER: dict[tuple[str, str], str] = {
    ("openai", "soonest"): "default",
    ("openai", "2h"): "default",
    ("openai", "8h"): "default",
    ("google", "deferred"): "deferred",
    **{("fake", t): t for t in ("soonest", "2h", "8h", "standard", "deferred")},
}
# Shown as the cost note of a turn the vendor documents as not billed.
NOT_BILLED = "not billed: the vendor documents this outcome as not billed"
# Shown as the cost note of a turn whose create was never sent (USAGE_NOT_SENT).
NOT_SENT = "not sent to the vendor, so not billed"
# Shown as the cost note of a finished turn whose token counts are unknown.
COUNT_UNKNOWN = "token count unknown"
# Shown as the cost note of a turn whose stored parts exceed their totals
# (Usage.parts_fit). The adapters never store such usage; this guards any other path.
COUNTS_CONTRADICT = "token counts contradict each other"
# Shown as the cost note of a priced unconfirmed turn. Its usage is priced at the broker
# tier the job requested, whatever tier the vendor names, so the vendor may bill more or
# less: an estimate, not an amount owed and not savings.
UNCONFIRMED_ESTIMATE = (
    "estimate at the requested tier's prices; the vendor has not confirmed this amount"
)


def billing_class(
    provider: str,
    tier: str,
    usage_basis: str | None,
    vendor_tier: str | None,
    *,
    discounted: bool = True,
) -> str:
    """CONFIRMED, UNCONFIRMED or UNBILLED for a finished turn.

    Confirmed needs usage from a terminal vendor response whose billing the vendor
    documents (``USAGE_FINAL``) and a served tier that matches the priced one. A
    vendor tier that the response names and that differs from the expected one is
    unconfirmed on every tier, undiscounted ones included: a Standard request served
    at a cheaper tier may cost less than its Standard price. Such a turn is not
    repriced at the tier the vendor names; the table has no rates for most of them.

    The vendor tier may be absent only on a tier whose cost equals the Standard cost
    (``discounted`` False, see ``PriceTable.discounted``): no vendor tier value is
    documented for Google Standard, and the turn's jobs, turns and tokens stay in the
    totals. On a discounted tier an absent vendor tier is unconfirmed.

    A finished turn always has a ``usage_basis`` (Store.update_turn records
    ``uncounted`` when nothing else does). One without it has no provenance, so it is
    unconfirmed, never counted as confirmed money.
    """
    if usage_basis in (USAGE_UNBILLED, USAGE_NOT_SENT):
        return UNBILLED
    if usage_basis != USAGE_FINAL:
        return UNCONFIRMED
    if vendor_tier is None:
        return UNCONFIRMED if discounted else CONFIRMED
    if vendor_tier != EXPECTED_VENDOR_TIER.get((provider, tier)):
        return UNCONFIRMED
    return CONFIRMED


@dataclass(frozen=True)
class ModelPrice:
    provider: str
    model: str
    input: Decimal
    cached_input: Decimal
    cache_write_30m: Decimal | None
    cache_write_12h: Decimal | None
    output: Decimal
    long_context_threshold: int | None
    long_context_input: Decimal | None
    long_context_cached_input: Decimal | None
    long_context_output: Decimal | None
    effective_from: float | None
    effective_until: float | None
    source_url: str
    checked_on: str
    # "repository": prices.json; "operator": the BROKER_PRICE_FILE that replaced it.
    origin: Literal["repository", "operator"] = "repository"
    # Cache-write rates for a request over long_context_threshold. None: the base rate.
    long_context_cache_write_30m: Decimal | None = None
    long_context_cache_write_12h: Decimal | None = None


@dataclass(frozen=True)
class TierPrice:
    provider: str
    tier: str
    discount: Decimal
    applies_to: frozenset[str]
    source_url: str
    checked_on: str


@dataclass(frozen=True)
class Cost:
    """Standard and tier cost of some usage. All None with a note when unpriced."""

    standard_usd: Decimal | None
    tier_usd: Decimal | None
    note: str | None = None

    @property
    def savings_usd(self) -> Decimal | None:
        if self.standard_usd is None or self.tier_usd is None:
            return None
        return self.standard_usd - self.tier_usd

    @property
    def savings_pct(self) -> Decimal | None:
        savings = self.savings_usd
        if savings is None or self.standard_usd is None or self.standard_usd == 0:
            return None
        return savings / self.standard_usd * 100

    def times(self, factor: int) -> Cost:
        """The cost of ``factor`` turns that each cost this much."""
        if self.standard_usd is None or self.tier_usd is None:
            return self
        return Cost(self.standard_usd * factor, self.tier_usd * factor, self.note)

    def as_dict(self) -> dict[str, Any]:
        return {
            "standard_cost_usd": money(self.standard_usd),
            "tier_cost_usd": money(self.tier_usd),
            "savings_usd": money(self.savings_usd),
            "savings_pct": pct(self.savings_pct),
            "note": self.note,
        }


@dataclass(frozen=True)
class Charge:
    """How a finished turn counts (``billing_class``) and the cost that goes with it.

    The savings ledger freezes this charge when the turn finishes and stores it on the
    turn too (turns.ledger_*), and the job and turn views show the stored one, so both
    always agree, whatever price table is loaded later. An unbilled turn costs zero at
    both prices, so its savings are zero. A turn without known token counts has no
    cost: unpriced, never priced at zero. An unconfirmed turn's cost is an estimate at
    the requested tier's prices (note ``UNCONFIRMED_ESTIMATE``).
    """

    billing: str
    cost: Cost


def _override[T](rate: Decimal | None, base: T) -> Decimal | T:
    """A long-context rate when one is set, zero included; otherwise the base rate."""
    return base if rate is None else rate


def money(value: Decimal | None) -> str | None:
    return None if value is None else str(value.quantize(MONEY_PLACES))


def pct(value: Decimal | None) -> float | None:
    return None if value is None else float(value.quantize(Decimal("0.01")))


class PriceTable:
    """The built-in table, with the operator price file merged on top when one is given.

    Both are validated here (see price_file.py); an invalid table raises PriceFileError.
    """

    def __init__(self, data: Mapping[str, Any], operator: OperatorPrices | None = None) -> None:
        # price_file imports this module for ModelPrice, so its import waits until here.
        from deferred_broker import price_file

        builtin = price_file.parse_builtin(data)
        self.version: str = builtin.version
        self.tiers: dict[tuple[str, str], TierPrice] = dict(builtin.tiers)
        self.models: list[ModelPrice] = price_file.merge(builtin, operator)
        self.operator_version: str | None = None if operator is None else operator.version
        # Tier key such as "openai/2h" to the models added to its built-in list.
        self.tier_models: dict[str, frozenset[str]] = (
            {} if operator is None else dict(operator.tier_models)
        )
        # Provider to the only models it accepts; a provider not listed accepts any model.
        self.allowed_models: dict[str, frozenset[str]] = (
            {} if operator is None else dict(operator.allowed_models)
        )
        builtin_keys = {(e.price.provider, e.price.model) for e in builtin.models}
        operator_keys = (
            set()
            if operator is None
            else {(e.price.provider, e.price.model) for e in operator.models}
        )
        self.overridden: frozenset[tuple[str, str]] = frozenset(operator_keys & builtin_keys)
        self.added: frozenset[tuple[str, str]] = frozenset(operator_keys - builtin_keys)

    @classmethod
    def load_default(cls) -> PriceTable:
        return cls.load(None)

    @classmethod
    def load(cls, operator_file: str | os.PathLike[str] | None) -> PriceTable:
        """The built-in table plus the operator file at ``operator_file``, if one is set."""
        from deferred_broker import price_file

        operator = None if operator_file is None else price_file.read_operator(operator_file)
        return cls(price_file.builtin_data(), operator)

    def summary(self) -> dict[str, object]:
        """Versions and counts for the startup log line. No prices."""
        return {
            "price_table_version": self.version,
            "operator_price_version": self.operator_version,
            "operator_models_overridden": len(self.overridden),
            "operator_models_added": len(self.added),
            "tier_models_added": sum(len(m) for m in self.tier_models.values()),
            "allowed_models_providers": sorted(self.allowed_models),
        }

    def tier_additions(self, provider: str, tier: str) -> frozenset[str]:
        return self.tier_models.get(f"{provider}/{tier}", frozenset())

    def model_allowed(self, provider: str, model: str) -> bool:
        allowed = self.allowed_models.get(provider)
        return allowed is None or model in allowed

    def model_price(self, provider: str, model: str, at: float) -> ModelPrice | None:
        for entry in self.models:
            if entry.provider != provider or entry.model != model:
                continue
            if entry.effective_from is not None and at < entry.effective_from:
                continue
            if entry.effective_until is not None and at >= entry.effective_until:
                continue
            return entry
        return None

    def has_model(self, provider: str, model: str) -> bool:
        return any(m.provider == provider and m.model == model for m in self.models)

    def discount(self, provider: str, tier: str) -> Decimal:
        entry = self.tiers.get((provider, tier))
        return entry.discount if entry is not None else Decimal(0)

    def discounted(self, provider: str, tier: str) -> bool:
        """False only for a listed tier whose cost always equals the Standard cost.

        That is a zero discount or a discount that applies to no token class. A tier
        the table does not list counts as discounted, so it keeps the strict check.
        """
        entry = self.tiers.get((provider, tier))
        return entry is None or (entry.discount != 0 and bool(entry.applies_to))

    def cost(self, provider: str, model: str, tier: str, usage: Usage, at: float) -> Cost:
        price = self.model_price(provider, model, at)
        tier_price = self.tiers.get((provider, tier))
        if price is None or tier_price is None:
            return Cost(None, None, PRICE_UNKNOWN)

        input_rate, cached_rate, output_rate = price.input, price.cached_input, price.output
        write_30m, write_12h = price.cache_write_30m, price.cache_write_12h
        threshold = price.long_context_threshold
        if threshold is not None and usage.input_tokens > threshold:
            # The long-context rates apply to the whole request: the OpenAI model pages
            # (checked 2026-11-29) say so for "more than 272K input tokens".
            # Unverified: the threshold is compared with the turn's total input tokens,
            # cached tokens included.
            # A long-context rate of 0 is a price; only a missing one (None) falls back.
            input_rate = _override(price.long_context_input, input_rate)
            cached_rate = _override(price.long_context_cached_input, cached_rate)
            output_rate = _override(price.long_context_output, output_rate)
            write_30m = _override(price.long_context_cache_write_30m, write_30m)
            write_12h = _override(price.long_context_cache_write_12h, write_12h)

        # Unverified: cached and cache-write tokens are subsets of input tokens.
        uncached = max(
            usage.input_tokens
            - usage.cached_input_tokens
            - usage.cache_write_30m_tokens
            - usage.cache_write_12h_tokens,
            0,
        )
        lines: list[tuple[str, int, Decimal | None]] = [
            ("input", uncached, input_rate),
            ("cached_input", usage.cached_input_tokens, cached_rate),
            ("cache_write", usage.cache_write_30m_tokens, write_30m),
            ("cache_write", usage.cache_write_12h_tokens, write_12h),
            ("output", usage.output_tokens, output_rate),
            # Unverified: thinking tokens are billed at the output rate.
            ("thinking", usage.thinking_tokens, output_rate),
            # Unverified: tool-use tokens are billed at the input rate, without discount.
            # Checked 2026-11-29: the Deferred page lists "input, output, and thinking tokens"
            # as discounted and the Agent Platform pricing page has no tool-use token rate.
            ("tool_use", usage.tool_use_tokens, input_rate),
        ]
        # Discount scope comes from prices.json `applies_to`. The discount applies to the
        # rate chosen above, long-context rates included: OpenAI states window rates as
        # "30% below Standard" and "40% below Standard", Google Deferred as a 50% discount
        # on Standard pay-as-you-go rates, and neither page excludes long-context requests
        # (both checked 2026-11-29).
        # Unverified: OpenAI 2h/8h discounts on cached input and cache writes; not applied.
        standard = Decimal(0)
        tiered = Decimal(0)
        for token_class, tokens, rate in lines:
            if tokens == 0:
                continue
            if rate is None:
                return Cost(None, None, PRICE_UNKNOWN)
            line = Decimal(tokens) * rate / MTOK
            standard += line
            if token_class in tier_price.applies_to:
                tiered += line * (1 - tier_price.discount)
            else:
                tiered += line
        return Cost(standard, tiered)


def charge(
    prices: PriceTable,
    provider: str,
    model: str,
    tier: str,
    usage: Usage | None,
    usage_basis: str | None,
    vendor_tier: str | None,
    at: float,
) -> Charge:
    """The billing class and cost of a finished turn, for the ledger and the views."""
    billing = billing_class(
        provider,
        tier,
        usage_basis,
        vendor_tier,
        discounted=prices.discounted(provider, tier),
    )
    if billing == UNBILLED:
        note = NOT_SENT if usage_basis == USAGE_NOT_SENT else NOT_BILLED
        return Charge(UNBILLED, Cost(Decimal(0), Decimal(0), note))
    if usage is None:
        # Billed or possibly billed, with unknown token counts: never confirmed.
        return Charge(UNCONFIRMED, Cost(None, None, COUNT_UNKNOWN))
    if not usage.parts_fit():
        # No price follows from counts that contradict each other (PriceTable.cost would
        # clamp the uncached remainder at zero): unconfirmed, amount unknown.
        return Charge(UNCONFIRMED, Cost(None, None, COUNTS_CONTRADICT))
    cost = prices.cost(provider, model, tier, usage, at)
    if billing == UNCONFIRMED and cost.note is None:
        cost = Cost(cost.standard_usd, cost.tier_usd, UNCONFIRMED_ESTIMATE)
    return Charge(billing, cost)
