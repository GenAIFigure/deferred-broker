"""The Deferred failure rules apply only to a response served at the Deferred tier.

Both rules come from the Deferred page: a failed single call is not billed, and in a
tool loop the completed calls before a failure are billed (``partial``). A failed
response with model output steps that does not name the Deferred tier has no
documented billing either way: ``undocumented`` with usage, ``uncounted`` without,
never ``partial`` (which says some work was billed).
"""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest
from conftest import AUTH, Clock, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import (
    UNCONFIRMED,
    USAGE_PARTIAL,
    USAGE_UNCOUNTED,
    USAGE_UNDOCUMENTED,
)
from deferred_broker.providers import google

NOVEMBER = datetime(2026, 11, 20, tzinfo=UTC).timestamp()
MILLION_INPUT = {"total_input_tokens": 1_000_000, "total_output_tokens": 0}


def failure_with_steps(service_tier: str | None, usage: dict | None) -> dict:
    """A failed interaction that shows a model output step."""
    answer = dict(fixture("google/derived_get_failed_error.json"))
    answer["steps"] = fixture("google/get_completed.json")["steps"]
    answer.pop("service_tier", None)
    if service_tier is not None:
        answer["service_tier"] = service_tier
    if usage is not None:
        answer["usage"] = usage
    return answer


@pytest.mark.parametrize("tier", ["standard", None])
def test_without_the_deferred_tier_and_without_usage_it_is_uncounted(tier):
    status = google.parse_interaction(failure_with_steps(tier, None))
    assert status.usage is None
    assert status.usage_basis == USAGE_UNCOUNTED


@pytest.mark.parametrize("tier", ["standard", None])
def test_without_the_deferred_tier_and_with_usage_it_is_undocumented(tier):
    status = google.parse_interaction(failure_with_steps(tier, MILLION_INPUT))
    assert status.usage is not None
    assert status.usage_basis == USAGE_UNDOCUMENTED


@pytest.mark.parametrize("usage", [None, MILLION_INPUT])
def test_at_the_deferred_tier_it_stays_partial(usage):
    status = google.parse_interaction(failure_with_steps("deferred", usage))
    assert status.usage_basis == USAGE_PARTIAL


async def test_a_standard_failure_with_steps_and_without_usage_is_of_unknown_amount(
    make_settings,
):
    answer = failure_with_steps("standard", None)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"id": answer["id"], "status": "queued"})
        return httpx.Response(200, json=answer)

    vendor = google.GoogleProvider(
        "project-1",
        google.StaticToken(SecretStr("token-1")),
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    clock = Clock(NOVEMBER)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": vendor}, clock=clock) as (client, app):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": "standard", "input": "x"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    (turn,) = view["turns"]
    assert (turn["usage_basis"], turn["billing"]) == (USAGE_UNCOUNTED, UNCONFIRMED)
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unknown_amount_turns"]) == (1, 1)
