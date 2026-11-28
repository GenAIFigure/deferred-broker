import pytest
from conftest import START

from deferred_broker.pricing import PriceTable
from deferred_broker.tiers import NoTierFits, TokenEstimate, catalogue, choose, estimate_tokens

PRICES = PriceTable.load_default()
EST = estimate_tokens("x" * 400, None, 1000, 1)


def pick(models, hours, turns=1, tier=None):
    estimate = estimate_tokens("x" * 400, None, 1000, turns)
    return choose(
        models=models,
        prices=PRICES,
        turns_expected=turns,
        estimate=estimate,
        now=START,
        deadline=None if hours is None else START + hours * 3600,
        explicit_tier=tier,
    )


def test_catalogue_entries():
    by_key = {t.key: t for t in catalogue(PRICES)}
    assert by_key["openai/2h"].target_hours == 2
    assert by_key["openai/8h"].target_hours == 8
    assert by_key["openai/soonest"].target_hours == 0
    assert by_key["google/standard"].target_hours == 0
    assert by_key["google/deferred"].target_hours == 24
    assert str(by_key["openai/2h"].discount) == "0.30"
    assert str(by_key["google/deferred"].discount) == "0.50"
    assert all(t.source_url and t.checked_on == "2026-11-28" for t in by_key.values())


# The four cases from the article, per provider, using only the broker's tiers.
@pytest.mark.parametrize(
    ("hours", "turns", "openai", "google"),
    [
        (1, 1, "soonest", "standard"),
        (10, 1, "8h", "standard"),
        (48, 1, "8h", "deferred"),
        (48, 3, "8h", "standard"),
    ],
)
def test_article_cases(hours, turns, openai, google):
    assert pick({"openai": "gpt-6.2-astra"}, hours, turns).tier.name == openai
    assert pick({"google": "gemini-4-argon"}, hours, turns).tier.name == google


def test_two_hour_window_when_eight_does_not_fit():
    assert pick({"openai": "gpt-6.2-astra"}, 5, 2).tier.name == "2h"


def test_auto_picks_cheapest_across_providers():
    decision = pick({"openai": "gpt-6.2-astra", "google": "gemini-4-argon"}, 48)
    assert (decision.provider, decision.tier.name) == ("google", "deferred")
    assert "cheapest" in decision.reason


def test_non_window_model_gets_soonest_only():
    assert pick({"openai": "gpt-other"}, 48).tier.name == "soonest"
    with pytest.raises(NoTierFits, match="not available"):
        pick({"openai": "gpt-other"}, None, tier="8h")


def test_explicit_tier_must_fit_deadline_and_names_fastest():
    with pytest.raises(NoTierFits, match="fastest option is openai/soonest"):
        pick({"openai": "gpt-6.2-astra"}, 4, tier="8h")
    decision = pick({"openai": "gpt-6.2-astra"}, None, tier="8h")
    assert decision.tier.name == "8h" and "explicitly" in decision.reason


def test_deadline_in_the_past():
    with pytest.raises(NoTierFits, match="not in the future"):
        pick({"openai": "gpt-6.2-astra"}, -1)


def test_ties_go_to_shorter_target():
    # Zero estimated tokens make every fake tier cost 0: the shortest target wins.
    estimate = TokenEstimate(0, 0, 1, "test")
    decision = choose(
        models={"fake": "fake-ok"},
        prices=PRICES,
        turns_expected=1,
        estimate=estimate,
        now=START,
        deadline=START + 100 * 3600,
        explicit_tier=None,
    )
    assert decision.tier.target_hours == 0


def test_planned_hours_and_estimate():
    decision = pick({"openai": "gpt-6.2-astra"}, 48, 3)
    assert decision.planned_hours == 24
    assert EST.input_tokens == 100 and EST.output_tokens == 1000


def test_long_context_threshold_applies_per_turn_in_the_estimate():
    # 50k input tokens per turn stays under the 200K per-turn threshold for any turn count.
    per_turn = []
    for turns in (1, 5):
        estimate = estimate_tokens("x" * 4 * 50_000, None, 1000, turns)
        decision = choose(
            models={"google": "gemini-3.1-pro-preview"},
            prices=PRICES,
            turns_expected=turns,
            estimate=estimate,
            now=START,
            deadline=None,
            explicit_tier="standard",
        )
        assert decision.cost.standard_usd is not None
        per_turn.append(decision.cost.standard_usd / turns)
    assert per_turn[0] == per_turn[1]
