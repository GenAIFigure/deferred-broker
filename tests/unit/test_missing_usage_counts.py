"""A usage object without a required token count is an unknown count, never zero.

The Google resume check then uses the previous turn's max_output_tokens as the
bound, and pricing leaves the turn unpriced and unconfirmed instead of pricing the
missing tokens at zero.
"""

from __future__ import annotations

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import UNCONFIRMED, USAGE_UNCOUNTED
from deferred_broker.providers import google, openai
from deferred_broker.providers.base import Usage
from deferred_broker.states import JobState

INPUT_ONLY = {"total_input_tokens": 50}


def test_google_usage_without_an_output_count_is_unknown():
    assert google.parse_usage(INPUT_ONLY) is None
    assert google.parse_usage({"total_output_tokens": 50}) is None
    # Counts the samples leave out when nothing was spent on them stay zero.
    assert google.parse_usage({"total_input_tokens": 27, "total_output_tokens": 41}) == Usage(
        input_tokens=27, output_tokens=41
    )


def test_openai_usage_without_an_output_count_is_unknown():
    assert openai.parse_usage({"input_tokens": 50}) is None
    assert openai.parse_usage({"input_tokens": 50, "output_tokens": 5}) == Usage(
        input_tokens=50, output_tokens=5
    )


def test_a_final_status_with_incomplete_usage_is_marked_uncounted():
    data = {**fixture("google/get_completed.json"), "usage": INPUT_ONLY}
    status = google.parse_interaction(data)
    assert status.state is JobState.COMPLETED
    assert status.usage is None
    assert status.usage_basis == USAGE_UNCOUNTED
    data = {**fixture("openai/get_completed.json"), "usage": {"input_tokens": 50}}
    status = openai.parse_response(data)
    assert (status.usage, status.usage_basis) == (None, USAGE_UNCOUNTED)


def stopped_vendor() -> google.GoogleProvider:
    """The real adapter: the turn stops in requires_continuation with input tokens only."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                200, json={"id": "v1_stop", "status": "queued", "service_tier": "deferred"}
            )
        return httpx.Response(
            200,
            json={
                "id": "v1_stop",
                "status": "requires_continuation",
                "service_tier": "deferred",
                "continuation_token": "tok",
                "usage": INPUT_ONLY,
            },
        )

    return google.GoogleProvider(
        "project-1",
        google.StaticToken(SecretStr("token-1")),
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


async def test_a_resume_limit_of_one_is_refused_when_the_output_count_is_missing(
    make_settings, clock
):
    # The previous turn's cap is 4,096; the vendor reported input tokens only.
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": stopped_vendor()}, clock=clock) as (
        client,
        app,
    ):
        body = {
            "provider": "google",
            "model": "gemini-4-argon",
            "tier": "deferred",
            "input": "x",
            "max_output_tokens": 4096,
        }
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        assert store.get_job(job_id).state is JobState.REQUIRES_CONTINUATION

        url = f"/jobs/{job_id}/continue"
        one = await client.post(url, json={"after_turn": 1, "max_output_tokens": 1}, headers=AUTH)
        assert one.status_code == 422, one.text
        assert "reported no token count for that turn" in one.text
        assert "send at least 4097" in one.text

        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        (turn,) = view["turns"]
        assert turn["usage"] is None
        assert (turn["usage_basis"], turn["billing"]) == (USAGE_UNCOUNTED, UNCONFIRMED)
        # Unpriced, not priced at zero output tokens.
        assert turn["cost"]["tier_cost_usd"] is None
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["totals"] == []
        (row,) = report["unconfirmed"]
        assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)
