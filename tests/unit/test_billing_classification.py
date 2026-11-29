"""One billing classification for the savings ledger and the job and turn views.

Money is confirmed only when the served tier matches the priced tier and the vendor
documents the outcome as billed. A turn the ledger counts as unbilled shows zero cost
and zero savings in job detail.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from conftest import AUTH, Clock, fixture, running

from deferred_broker.pricing import (
    CONFIRMED,
    UNBILLED,
    UNCONFIRMED,
    USAGE_FINAL,
    USAGE_UNBILLED,
    USAGE_UNDOCUMENTED,
    PriceTable,
    billing_class,
    charge,
)
from deferred_broker.providers import google, openai
from deferred_broker.providers.base import TurnHandle, TurnStatus, Usage
from deferred_broker.states import JobState

# Argon list prices before 1 December 2026: $2.00 input per 1M tokens, Deferred 50% off.
NOVEMBER = datetime(2026, 11, 20, tzinfo=UTC).timestamp()
MILLION_INPUT = Usage(input_tokens=1_000_000)


class Stub:
    """A vendor whose create queues and whose every fetch returns ``answer``."""

    supports_followups = True
    time_scale = 1.0

    def __init__(self, name: str, tiers: tuple[str, ...], answer: TurnStatus) -> None:
        self.name = name
        self.tiers = tiers
        self.answer = answer

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        return TurnHandle("v1_stub", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def fetch(self, vendor_id):
        return self.answer

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def finished_job(make_settings, clock, stub: Stub, body: dict) -> tuple[dict, dict]:
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={stub.name: stub}, clock=clock) as (client, app):
        response = await client.post("/jobs", json={"input": "hello", **body}, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        turn = app.state.store.latest_turn(job_id)
        app.state.store.update_turn(turn.id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    return view, report


# The rule


def test_a_reported_vendor_tier_that_differs_is_unconfirmed_on_every_tier():
    # Undiscounted tiers too: a Standard request served at another tier may cost less.
    assert billing_class("google", "standard", USAGE_FINAL, "deferred", discounted=False) == (
        UNCONFIRMED
    )
    assert billing_class("openai", "soonest", USAGE_FINAL, "flex", discounted=False) == (
        UNCONFIRMED
    )
    assert billing_class("openai", "2h", USAGE_FINAL, "flex") == UNCONFIRMED


def test_an_undiscounted_tier_is_confirmed_at_its_own_or_no_vendor_tier():
    assert billing_class("openai", "soonest", USAGE_FINAL, "default", discounted=False) == (
        CONFIRMED
    )
    assert billing_class("openai", "soonest", USAGE_FINAL, None, discounted=False) == CONFIRMED
    assert billing_class("google", "standard", USAGE_FINAL, None, discounted=False) == CONFIRMED
    # A discounted tier still needs the vendor to name the priced tier.
    assert billing_class("openai", "2h", USAGE_FINAL, None) == UNCONFIRMED
    assert billing_class("openai", "2h", USAGE_FINAL, "default") == CONFIRMED


def test_an_outcome_of_undocumented_billing_is_unconfirmed():
    assert billing_class("openai", "2h", USAGE_UNDOCUMENTED, "default") == UNCONFIRMED
    assert billing_class("openai", "soonest", USAGE_UNDOCUMENTED, None, discounted=False) == (
        UNCONFIRMED
    )


def test_charge_of_an_unbilled_turn_is_zero():
    prices = PriceTable.load_default()
    usage = Usage(input_tokens=1000, output_tokens=500)
    charged = charge(
        prices, "google", "gemini-4-argon", "deferred", usage, USAGE_UNBILLED, "deferred", NOVEMBER
    )
    assert charged.billing == UNBILLED
    assert (charged.cost.standard_usd, charged.cost.tier_usd) == (0, 0)
    assert charged.cost.savings_usd == 0


# The Argon example: a Google Standard request whose response names Deferred


async def test_a_google_standard_turn_served_as_deferred_is_not_confirmed_money(make_settings):
    clock = Clock(NOVEMBER)
    stub = Stub(
        "google",
        ("standard", "deferred"),
        TurnStatus(JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred"),
    )
    body = {"provider": "google", "model": "gemini-4-argon", "tier": "standard"}
    view, report = await finished_job(make_settings, clock, stub, body)
    (turn,) = view["turns"]
    assert turn["vendor_tier"] == "deferred"
    assert turn["billing"] == UNCONFIRMED
    # Priced at the broker tier, not repriced at the tier the vendor names.
    assert turn["cost"]["standard_cost_usd"] == "2.000000"
    assert turn["cost"]["tier_cost_usd"] == "2.000000"
    # Not $2 actual with zero savings in the confirmed totals: the vendor may bill $1.
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["provider"], row["tier"], row["unconfirmed_turns"]) == ("google", "standard", 1)
    assert row["partial_estimate_standard_usd"] == "2.000000"
    assert row["partial_estimate_requested_tier_usd"] == "2.000000"


async def test_a_google_standard_turn_without_a_vendor_tier_stays_confirmed(make_settings):
    clock = Clock(NOVEMBER)
    stub = Stub(
        "google",
        ("standard", "deferred"),
        TurnStatus(JobState.COMPLETED, "completed", "out", MILLION_INPUT),
    )
    body = {"provider": "google", "model": "gemini-4-argon", "tier": "standard"}
    view, report = await finished_job(make_settings, clock, stub, body)
    assert view["turns"][0]["billing"] == CONFIRMED
    (row,) = report["totals"]
    assert (row["actual_cost_usd"], row["savings_usd"]) == ("2.000000", "0.000000")
    assert report["unconfirmed"] == []


async def test_a_google_deferred_turn_at_the_priced_tier_is_confirmed_at_one_dollar(
    make_settings,
):
    clock = Clock(NOVEMBER)
    stub = Stub(
        "google",
        ("standard", "deferred"),
        TurnStatus(JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred"),
    )
    body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred"}
    view, report = await finished_job(make_settings, clock, stub, body)
    assert view["turns"][0]["billing"] == CONFIRMED
    (row,) = report["totals"]
    assert (row["standard_cost_usd"], row["actual_cost_usd"], row["savings_usd"]) == (
        "2.000000",
        "1.000000",
        "1.000000",
    )


# OpenAI failed or cancelled responses with usage


def test_openai_failed_and_cancelled_responses_with_usage_have_undocumented_billing():
    usage = {"input_tokens": 1000, "output_tokens": 500}
    for name in ("openai/derived_get_failed.json", "openai/cancel_cancelled.json"):
        data = {**fixture(name), "usage": usage, "service_tier": "default"}
        status = openai.parse_response(data)
        assert status.state in (JobState.FAILED, JobState.CANCELLED)
        assert status.usage_basis == USAGE_UNDOCUMENTED, name
    completed = openai.parse_response(fixture("openai/get_completed.json"))
    assert completed.usage_basis is None
    incomplete = openai.parse_response(fixture("openai/derived_get_incomplete.json"))
    assert incomplete.usage_basis is None


async def test_an_openai_failure_with_usage_at_the_expected_tier_is_not_confirmed_money(
    make_settings, clock
):
    data = {
        **fixture("openai/derived_get_failed.json"),
        "usage": {"input_tokens": 1000, "output_tokens": 500},
        "service_tier": "default",
    }
    stub = Stub("openai", ("soonest", "2h", "8h"), openai.parse_response(data))
    body = {"provider": "openai", "model": "gpt-6-luna", "tier": "2h"}
    view, report = await finished_job(make_settings, clock, stub, body)
    (turn,) = view["turns"]
    assert (turn["state"], turn["usage_basis"], turn["billing"]) == (
        "failed",
        USAGE_UNDOCUMENTED,
        UNCONFIRMED,
    )
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)


# Job detail agrees with the ledger on an unbilled turn


async def test_an_unbilled_turn_shows_zero_cost_and_zero_savings_in_job_detail(
    make_settings,
):
    clock = Clock(NOVEMBER)
    data = {
        **fixture("google/derived_get_failed_error.json"),
        "usage": {"total_input_tokens": 1_000_000, "total_output_tokens": 0},
    }
    stub = Stub("google", ("standard", "deferred"), google.parse_interaction(data))
    body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred"}
    view, report = await finished_job(make_settings, clock, stub, body)
    (turn,) = view["turns"]
    assert turn["billing"] == UNBILLED
    cost = turn["cost"]
    assert cost["tier_cost_usd"] == "0.000000"
    assert cost["savings_usd"] == "0.000000"
    assert Decimal(cost["standard_cost_usd"]) == 0
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (0, 1)
    assert row["partial_estimate_standard_usd"] == "0.000000"
