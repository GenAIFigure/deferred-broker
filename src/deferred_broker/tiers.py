"""Tier catalogue and deadline-aware tier choice.

Planning assumption: a job with ``turns_expected`` turns needs at most
``target_hours * turns_expected`` hours, because each turn starts after the
previous one finished and each vendor target applies per request.

``soonest`` (OpenAI) and ``standard`` (Google) have no vendor completion target:
the vendors document no time bound for them. Their ``completion_target_hours``
is None, a choice of one is a best-effort choice, and the job has no finish bound.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from decimal import Decimal

from deferred_broker.pricing import Cost, PriceTable
from deferred_broker.providers.base import Usage

OPENAI_BG = "https://developers.openai.com/api/docs/guides/background"
GOOGLE_DEF = "https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier"
CHECKED_ON = "2026-11-28"

OPENAI_WINDOW_MODELS = frozenset({"gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6-luna"})
GOOGLE_DEFERRED_MODELS = frozenset(
    {
        "gemini-4-neon",
        "gemini-4-hydrogen",
        "gemini-4-carbon",
        "gemini-4-argon",
        "gemini-3.8-flash",
        "gemini-3.7-flash",
        "gemini-3.6-flash",
        "gemini-3.5-flash",
        "gemini-3.5-flash-lite",
        "gemini-3.1-flash-lite",
        "gemini-3.1-pro-preview",
    }
)
FAKE_MODELS = frozenset(
    {
        "fake-ok",
        "fake-fail",
        "fake-tool",
        "fake-expire",
        "fake-incomplete",
        "fake-slow",
        "fake-cancel-race",
    }
)


@dataclass(frozen=True)
class Tier:
    provider: str
    name: str
    # Basis for poll delays and the overdue check; 0 for a tier without a target.
    target_hours: float
    discount: Decimal
    followups: bool
    models: frozenset[str] | None  # None: any model of the provider
    source_url: str
    checked_on: str
    # The vendor's completion target per turn; None when the vendor states none.
    completion_target_hours: float | None = None

    @property
    def best_effort(self) -> bool:
        return self.completion_target_hours is None

    def supports(self, model: str) -> bool:
        return self.models is None or model in self.models

    @property
    def key(self) -> str:
        return f"{self.provider}/{self.name}"


# provider, tier, vendor target hours per turn (None: no target), follow-ups, models, source
_CATALOGUE: list[tuple[str, str, float | None, bool, frozenset[str] | None, str]] = [
    ("openai", "soonest", None, True, None, OPENAI_BG),
    ("openai", "2h", 2.0, True, OPENAI_WINDOW_MODELS, OPENAI_BG),
    ("openai", "8h", 8.0, True, OPENAI_WINDOW_MODELS, OPENAI_BG),
    ("google", "standard", None, True, None, GOOGLE_DEF),
    ("google", "deferred", 24.0, True, GOOGLE_DEFERRED_MODELS, GOOGLE_DEF),
    ("fake", "soonest", None, True, FAKE_MODELS, "fake"),
    ("fake", "2h", 2.0, True, FAKE_MODELS, "fake"),
    ("fake", "8h", 8.0, True, FAKE_MODELS, "fake"),
    ("fake", "standard", None, True, FAKE_MODELS, "fake"),
    ("fake", "deferred", 24.0, True, FAKE_MODELS, "fake"),
]


def tier_model_lists() -> dict[str, frozenset[str] | None]:
    """Built-in model list per tier key such as ``openai/2h``; None accepts any model."""
    return {f"{provider}/{name}": models for provider, name, _h, _f, models, _s in _CATALOGUE}


def catalogue(prices: PriceTable) -> list[Tier]:
    """The tiers, with models the operator price file adds to a tier's fixed list."""
    return [
        Tier(
            provider,
            name,
            0.0 if hours is None else hours,
            prices.discount(provider, name),
            followups,
            None if models is None else models | prices.tier_additions(provider, name),
            src,
            CHECKED_ON,
            completion_target_hours=hours,
        )
        for provider, name, hours, followups, models, src in _CATALOGUE
    ]


def find_tier(prices: PriceTable, provider: str, name: str) -> Tier | None:
    for tier in catalogue(prices):
        if tier.provider == provider and tier.name == name:
            return tier
    return None


@dataclass(frozen=True)
class TokenEstimate:
    input_tokens: int
    output_tokens: int
    turns: int
    method: str

    def turn_usage(self) -> Usage:
        """Usage of one turn. Thresholds such as long-context rates apply per turn."""
        return Usage(input_tokens=self.input_tokens, output_tokens=self.output_tokens)

    def as_dict(self) -> dict[str, object]:
        return {
            "input_tokens_per_turn": self.input_tokens,
            "output_tokens_per_turn": self.output_tokens,
            "turns": self.turns,
            "method": self.method,
        }


def estimate_tokens(
    text: str, instructions: str | None, max_output: int, turns: int
) -> TokenEstimate:
    chars = len(text) + len(instructions or "")
    return TokenEstimate(
        input_tokens=max(1, math.ceil(chars / 4)),
        output_tokens=max_output,
        turns=turns,
        method=(
            "input: characters / 4 (rough heuristic); output: max_output_tokens as an upper "
            "bound; one turn is priced, then multiplied by turns_expected; no cache or "
            "thinking tokens assumed"
        ),
    )


@dataclass(frozen=True)
class Decision:
    provider: str
    model: str
    tier: Tier
    cost: Cost
    # None for a best-effort tier: no vendor target, so no finish bound.
    planned_hours: float | None
    reason: str


class NoTierFits(ValueError):
    pass


def _cost_key(option: tuple[Tier, str, Cost]) -> tuple[bool, Decimal, Decimal, float]:
    tier, _model, cost = option
    if cost.tier_usd is None:
        # Unpriced options rank after priced ones, by discount.
        return (True, Decimal(0), -tier.discount, tier.target_hours)
    return (False, cost.tier_usd, Decimal(0), tier.target_hours)


def choose(
    *,
    models: dict[str, str],
    prices: PriceTable,
    turns_expected: int,
    estimate: TokenEstimate,
    now: float,
    deadline: float | None,
    explicit_tier: str | None,
) -> Decision:
    """Pick a tier for the given ``{provider: model}`` candidates.

    With an explicit tier, that tier is used if it exists for a candidate and
    fits the deadline when one is given. Otherwise every candidate tier whose
    planned hours fit before the deadline competes on estimated cost; ties go
    to the shorter target. A candidate whose model the operator price file does
    not allow for its provider (``allowed_models``) is skipped.
    """
    allowed = {p: m for p, m in models.items() if prices.model_allowed(p, m)}
    skipped = [f"{p}:{m}" for p, m in models.items() if p not in allowed]
    if not allowed:
        if len(models) == 1:
            only_provider, only_model = next(iter(models.items()))
            raise NoTierFits(
                f"model {only_model!r} is not allowed for provider {only_provider} "
                "(allowed_models in the operator price file)"
            )
        raise NoTierFits(
            f"none of the models is allowed: {', '.join(skipped)} "
            "(allowed_models in the operator price file)"
        )
    models = allowed

    available: list[tuple[Tier, str, Cost]] = []
    for tier in catalogue(prices):
        model = models.get(tier.provider)
        if model is None or not tier.supports(model):
            continue
        per_turn = prices.cost(tier.provider, model, tier.name, estimate.turn_usage(), now)
        cost = per_turn.times(estimate.turns)
        available.append((tier, model, cost))

    options = [o for o in available if explicit_tier is None or o[0].name == explicit_tier]
    if not options:
        names = ", ".join(f"{p}:{m}" for p, m in models.items())
        if explicit_tier is not None:
            raise NoTierFits(f"tier {explicit_tier!r} is not available for {names}")
        raise NoTierFits(f"no tier is available for {names}")

    hours_left = None if deadline is None else (deadline - now) / 3600
    if hours_left is not None:
        if hours_left <= 0:
            raise NoTierFits("deadline is not in the future")
        # A tier without a vendor target cannot be shown to fit or to miss the deadline;
        # it stays a candidate, and choosing it is reported as best effort.
        fitting = [
            o
            for o in options
            if o[0].completion_target_hours is None
            or o[0].completion_target_hours * turns_expected <= hours_left
        ]
        if not fitting:
            # Only an explicit tier gets here: a best-effort tier always stays a candidate.
            fastest = min(available, key=lambda o: o[0].target_hours)[0]
            hint = (
                f"fastest option is {fastest.key}, best effort without a vendor completion target"
                if fastest.best_effort
                else f"fastest option is {fastest.key} with {fastest.target_hours:g}h per turn"
            )
            raise NoTierFits(
                f"no tier meets the deadline ({hours_left:.1f}h for {turns_expected} turn(s)); "
                + hint
            )
        options = fitting

    options.sort(key=_cost_key)
    tier, model, cost = options[0]
    target = tier.completion_target_hours
    planned = None if target is None else target * turns_expected
    best_effort = best_effort_note(tier)
    priced = "estimated tier cost" if cost.tier_usd is not None else "price unknown, by discount"
    if explicit_tier is not None:
        reason = f"tier {tier.key} set explicitly"
        if planned is None:
            reason += f"; {best_effort}"
    else:
        if planned is None:
            within = f" within {hours_left:.1f}h" if hours_left is not None else ""
            reason = (
                f"{best_effort}; it is the cheapest of {len(options)} option(s){within} "
                f"for {turns_expected} turn(s) ({priced})"
            )
        elif hours_left is not None:
            reason = (
                f"{tier.key} plans {planned:g}h for {turns_expected} turn(s) within "
                f"{hours_left:.1f}h and is the cheapest of {len(options)} fitting option(s) "
                f"({priced})"
            )
        else:
            reason = f"{tier.key} is the cheapest of {len(options)} option(s) ({priced})"
        if skipped:
            reason += f"; not allowed by the operator price file: {', '.join(skipped)}"
    return Decision(tier.provider, model, tier, cost, planned, reason)


def best_effort_note(tier: Tier) -> str:
    return (
        f"best effort: {tier.key} has no vendor completion target, so the job has no finish bound"
    )


# The automatic decision 1.2 stored for a deadline job on a tier without a target.
_PLANNED_ZERO = re.compile(
    r"(?P<key>\S+) plans 0h for (?P<turns>\d+) turn\(s\) within (?P<hours>[0-9.]+)h "
    r"and is the cheapest of (?P<options>\d+) fitting option\(s\) \((?P<priced>[^)]*)\)"
    r"(?P<rest>.*)",
    re.DOTALL,
)


def best_effort_decision(tier: Tier, reason: str) -> str | None:
    """The decision as 1.3 words it, for a best-effort job stored before 1.3; else None.

    1.2 treated a tier without a vendor target as 0 hours, so its automatic decision
    says "<tier> plans 0h ...", and an explicit one does not say it is best effort.
    Job detail shows this text instead and keeps the stored one apart; the row itself
    is never rewritten. Returns None for a decision that needs no change.
    """
    if not tier.best_effort or "best effort" in reason:
        return None
    note = best_effort_note(tier)
    old = _PLANNED_ZERO.fullmatch(reason)
    if old is not None and old["key"] == tier.key:
        return (
            f"{note}; it is the cheapest of {old['options']} option(s) within "
            f"{old['hours']}h for {old['turns']} turn(s) ({old['priced']}){old['rest']}"
        )
    if " plans 0h " in reason:
        # A wording this function does not know: the stored text stays apart only.
        return note
    return f"{reason}; {note}"
