"""Dated price table, turn cost and savings maths. Money is Decimal throughout."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from importlib import resources
from typing import Any

from deferred_broker.providers.base import Usage

MTOK = Decimal(1_000_000)
MONEY_PLACES = Decimal("0.000001")
PRICE_UNKNOWN = "price unknown"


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


def money(value: Decimal | None) -> str | None:
    return None if value is None else str(value.quantize(MONEY_PLACES))


def pct(value: Decimal | None) -> float | None:
    return None if value is None else float(value.quantize(Decimal("0.01")))


def _dec(value: Any) -> Decimal | None:
    return None if value is None else Decimal(str(value))


def _instant(value: str | None) -> float | None:
    # Unverified: the timezone of vendor price changes; boundaries are applied at 00:00 UTC.
    return None if value is None else datetime.fromisoformat(value).timestamp()


class PriceTable:
    def __init__(self, data: dict[str, Any]) -> None:
        self.version: str = data["version"]
        self.models: list[ModelPrice] = [
            ModelPrice(
                provider=m["provider"],
                model=m["model"],
                input=Decimal(m["input_usd_per_mtok"]),
                cached_input=Decimal(m["cached_input_usd_per_mtok"]),
                cache_write_30m=_dec(m.get("cache_write_30m_usd_per_mtok")),
                cache_write_12h=_dec(m.get("cache_write_12h_usd_per_mtok")),
                output=Decimal(m["output_usd_per_mtok"]),
                long_context_threshold=m.get("long_context_threshold"),
                long_context_input=_dec(m.get("long_context_input_usd_per_mtok")),
                long_context_cached_input=_dec(m.get("long_context_cached_input_usd_per_mtok")),
                long_context_output=_dec(m.get("long_context_output_usd_per_mtok")),
                effective_from=_instant(m.get("effective_from")),
                effective_until=_instant(m.get("effective_until")),
                source_url=m["source_url"],
                checked_on=m["checked_on"],
            )
            for m in data["models"]
        ]
        self.tiers: dict[tuple[str, str], TierPrice] = {
            (t["provider"], t["tier"]): TierPrice(
                provider=t["provider"],
                tier=t["tier"],
                discount=Decimal(t["discount"]),
                applies_to=frozenset(t["applies_to"]),
                source_url=t["source_url"],
                checked_on=t["checked_on"],
            )
            for t in data["tiers"]
        }

    @classmethod
    def load_default(cls) -> PriceTable:
        text = resources.files("deferred_broker").joinpath("prices.json").read_text("utf-8")
        return cls(json.loads(text))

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

    def cost(self, provider: str, model: str, tier: str, usage: Usage, at: float) -> Cost:
        price = self.model_price(provider, model, at)
        tier_price = self.tiers.get((provider, tier))
        if price is None or tier_price is None:
            return Cost(None, None, PRICE_UNKNOWN)

        input_rate, cached_rate, output_rate = price.input, price.cached_input, price.output
        threshold = price.long_context_threshold
        if threshold is not None and usage.input_tokens > threshold:
            # Unverified: the long-context threshold is compared with the turn's input tokens.
            input_rate = price.long_context_input or input_rate
            cached_rate = price.long_context_cached_input or cached_rate
            output_rate = price.long_context_output or output_rate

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
            ("cache_write", usage.cache_write_30m_tokens, price.cache_write_30m),
            ("cache_write", usage.cache_write_12h_tokens, price.cache_write_12h),
            ("output", usage.output_tokens, output_rate),
            # Unverified: thinking tokens are billed at the output rate.
            ("thinking", usage.thinking_tokens, output_rate),
            # Unverified: tool-use tokens are billed at the input rate, without discount.
            # Checked 2026-11-29: the Deferred page lists "input, output, and thinking tokens"
            # as discounted and the Agent Platform pricing page has no tool-use token rate.
            ("tool_use", usage.tool_use_tokens, input_rate),
        ]
        # Discount scope comes from prices.json `applies_to`.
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
