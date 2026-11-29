"""A cancelled Google interaction with usage is not confirmed money.

No vendor text in the repository says how a cancelled interaction is billed, on any
tier, so its usage is kept apart as unconfirmed (``undocumented``), as for OpenAI
failed or cancelled responses with usage.
"""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from conftest import AUTH, Clock, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import UNCONFIRMED, USAGE_UNCOUNTED, USAGE_UNDOCUMENTED
from deferred_broker.providers import google
from deferred_broker.states import JobState

# Argon list prices before 1 December 2026: $2.00 input per 1M tokens, Deferred 50% off.
NOVEMBER = datetime(2026, 11, 20, tzinfo=UTC).timestamp()
MILLION_INPUT = {"total_input_tokens": 1_000_000, "total_output_tokens": 0}


def cancelled(usage: dict | None) -> dict:
    answer = dict(fixture("google/cancel_response.json"))
    if usage is not None:
        answer["usage"] = usage
    return answer


def vendor(answer: dict) -> google.GoogleProvider:
    """The real adapter against a vendor that queues every create and answers ``answer``."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            queued = {"id": answer["id"], "status": "queued", "service_tier": "deferred"}
            return httpx.Response(200, json=queued)
        return httpx.Response(200, json=answer)

    return google.GoogleProvider(
        "project-1",
        google.StaticToken(SecretStr("token-1")),
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


def test_a_cancelled_interaction_with_usage_has_undocumented_billing():
    status = google.parse_interaction(cancelled(MILLION_INPUT))
    assert status.state is JobState.CANCELLED
    assert status.vendor_tier == "deferred"
    assert status.usage is not None
    assert status.usage_basis == USAGE_UNDOCUMENTED


def test_a_cancelled_interaction_without_usage_keeps_unknown_counts():
    status = google.parse_interaction(cancelled(None))
    assert status.usage is None
    # The poller records a final status without usage as uncounted.
    assert status.usage_basis in (None, USAGE_UNCOUNTED)


async def test_a_cancelled_interaction_with_usage_stays_out_of_the_totals(make_settings):
    clock = Clock(NOVEMBER)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    answer = cancelled(MILLION_INPUT)
    async with running(settings, providers={"google": vendor(answer)}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred", "input": "x"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    (turn,) = view["turns"]
    assert turn["state"] == "cancelled"
    assert (turn["usage_basis"], turn["billing"]) == (USAGE_UNDOCUMENTED, UNCONFIRMED)
    # Not $1 actual with $1 savings in the confirmed totals.
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)
