"""A failed Google interaction is reported as not billed only with evidence for it.

The documented no-charge rule for failed single-call turns is on the Deferred tier
page. A failure whose response names another tier, or names no tier, has no
documented billing: it is an unconfirmed turn, never a free one and never confirmed
money.
"""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from conftest import AUTH, Clock, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import (
    UNBILLED,
    UNCONFIRMED,
    USAGE_UNBILLED,
    USAGE_UNCOUNTED,
    USAGE_UNDOCUMENTED,
)
from deferred_broker.providers import google
from deferred_broker.states import JobState

# Argon list prices before 1 December 2026: $2.00 input per 1M tokens.
NOVEMBER = datetime(2026, 11, 20, tzinfo=UTC).timestamp()
MILLION_INPUT = {"total_input_tokens": 1_000_000, "total_output_tokens": 0}


def failure(service_tier: str | None, usage: dict | None) -> dict:
    """A failed interaction without model output or function call steps."""
    answer = dict(fixture("google/derived_get_failed_error.json"))
    answer.pop("service_tier", None)
    if service_tier is not None:
        answer["service_tier"] = service_tier
    if usage is not None:
        answer["usage"] = usage
    return answer


def vendor(answer: dict) -> google.GoogleProvider:
    """The real adapter against a vendor that queues every create and answers ``answer``."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            queued = {"id": answer["id"], "status": "queued"}
            if "service_tier" in answer:
                queued["service_tier"] = answer["service_tier"]
            return httpx.Response(200, json=queued)
        return httpx.Response(200, json=answer)

    return google.GoogleProvider(
        "project-1",
        google.StaticToken(SecretStr("token-1")),
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


async def failed_job(make_settings, tier: str, answer: dict) -> tuple[dict, dict]:
    clock = Clock(NOVEMBER)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": vendor(answer)}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": tier, "input": "x"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    return view, report


# The adapter


def test_a_failure_that_names_the_standard_tier_is_not_read_as_unbilled():
    status = google.parse_interaction(failure("standard", MILLION_INPUT))
    assert status.state is JobState.FAILED
    assert status.vendor_tier == "standard"
    assert status.usage is not None
    assert status.usage_basis != USAGE_UNBILLED
    assert status.usage_basis == USAGE_UNDOCUMENTED


def test_a_failure_that_names_no_tier_is_not_read_as_unbilled():
    status = google.parse_interaction(failure(None, MILLION_INPUT))
    assert status.vendor_tier is None
    assert status.usage_basis == USAGE_UNDOCUMENTED


def test_a_failure_without_usage_and_without_the_deferred_tier_has_unknown_counts():
    for tier in ("standard", None):
        status = google.parse_interaction(failure(tier, None))
        assert status.usage is None
        assert status.usage_basis in (None, USAGE_UNCOUNTED), tier


def test_a_failure_that_names_the_deferred_tier_stays_unbilled():
    status = google.parse_interaction(failure("deferred", MILLION_INPUT))
    assert status.usage_basis == USAGE_UNBILLED


# Job detail and /savings


async def test_a_standard_failure_with_usage_is_unconfirmed_and_not_free(make_settings):
    view, report = await failed_job(make_settings, "standard", failure("standard", MILLION_INPUT))
    (turn,) = view["turns"]
    assert turn["state"] == "failed"
    assert turn["billing"] == UNCONFIRMED
    # Not shown as zero: the cost is the estimate at the requested tier's prices.
    assert turn["cost"]["tier_cost_usd"] == "2.000000"
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["provider"], row["tier"]) == ("google", "standard")
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)


async def test_a_standard_failure_without_a_tier_or_usage_is_of_unknown_amount(make_settings):
    view, report = await failed_job(make_settings, "standard", failure(None, None))
    (turn,) = view["turns"]
    assert turn["billing"] == UNCONFIRMED
    assert turn["usage_basis"] == USAGE_UNCOUNTED
    assert turn["cost"]["tier_cost_usd"] is None
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unknown_amount_turns"], row["unbilled_turns"]) == (
        1,
        1,
        0,
    )


async def test_a_deferred_failure_without_steps_stays_unbilled(make_settings):
    view, report = await failed_job(make_settings, "deferred", failure("deferred", MILLION_INPUT))
    (turn,) = view["turns"]
    assert turn["billing"] == UNBILLED
    assert turn["cost"]["tier_cost_usd"] == "0.000000"
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (0, 1)
