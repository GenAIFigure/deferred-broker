"""F17: a tier without a vendor completion target is best effort, with no finish bound."""

from __future__ import annotations

from conftest import AUTH, running

from deferred_broker.pricing import PriceTable
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.tiers import NoTierFits, TokenEstimate, catalogue, choose

PRICES = PriceTable.load_default()
NOW = 1_800_000_000.0
ESTIMATE = TokenEstimate(input_tokens=100, output_tokens=100, turns=1, method="t")


def _choose(models: dict[str, str], deadline_hours: float | None, tier: str | None = None):
    return choose(
        models=models,
        prices=PRICES,
        turns_expected=1,
        estimate=ESTIMATE,
        now=NOW,
        deadline=None if deadline_hours is None else NOW + deadline_hours * 3600,
        explicit_tier=tier,
    )


def test_catalogue_marks_tiers_without_a_target():
    by_key = {t.key: t for t in catalogue(PRICES)}
    for key in ("openai/soonest", "google/standard", "fake/soonest", "fake/standard"):
        assert by_key[key].completion_target_hours is None
        assert by_key[key].best_effort
    assert by_key["openai/2h"].completion_target_hours == 2
    assert by_key["google/deferred"].completion_target_hours == 24
    assert not by_key["openai/8h"].best_effort


def test_deadline_shorter_than_every_window_is_best_effort():
    # Before the fix: planned_hours 0.0 and "plans 0h ... within 1.0h".
    decision = _choose({"openai": "gpt-6.2-sol"}, deadline_hours=1)
    assert decision.tier.key == "openai/soonest"
    assert decision.planned_hours is None
    assert "best effort" in decision.reason
    assert "plans 0h" not in decision.reason


def test_google_standard_is_best_effort_too():
    decision = _choose({"google": "gemini-4-neon"}, deadline_hours=2)
    assert decision.tier.key == "google/standard"
    assert decision.planned_hours is None
    assert "best effort" in decision.reason


def test_a_known_target_keeps_its_plan():
    decision = _choose({"openai": "gpt-6.2-sol"}, deadline_hours=48)
    assert decision.tier.key == "openai/8h"
    assert decision.planned_hours == 8
    assert "best effort" not in decision.reason


def test_explicit_best_effort_tier_says_so():
    decision = _choose({"openai": "gpt-6.2-sol"}, deadline_hours=None, tier="soonest")
    assert decision.planned_hours is None
    assert decision.reason.startswith("tier openai/soonest set explicitly; best effort")


def test_explicit_window_that_misses_the_deadline_names_the_best_effort_option():
    try:
        _choose({"openai": "gpt-6.2-sol"}, deadline_hours=1, tier="8h")
    except NoTierFits as exc:
        message = str(exc)
    else:
        raise AssertionError("expected NoTierFits")
    assert "fastest option is openai/soonest, best effort" in message
    assert "0h per turn" not in message


async def test_job_view_has_null_worst_case_finish_for_best_effort(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-ok", "input": "hello", "deadline_hours": 1}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job = response.json()
        assert job["tier"] == "soonest"
        assert job["worst_case_finish"] is None
        assert "best effort" in job["decision"]
        again = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert again["worst_case_finish"] is None

        window = {**body, "deadline_hours": 48}
        response = await client.post("/jobs", json=window, headers=AUTH)
        job = response.json()
        assert job["tier"] == "deferred"
        assert job["worst_case_finish"] is not None
        assert "best effort" not in job["decision"]
