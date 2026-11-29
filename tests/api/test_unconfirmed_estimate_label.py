"""The money of unconfirmed turns is a partial sum of estimates at requested-tier prices.

It is no bound in either direction: a Standard request whose response names Deferred
is estimated at the Standard price although the vendor may bill the Deferred price,
and a turn without token counts adds nothing. /savings names the figures as estimates
and does not call them a lower bound, in the response and in the OpenAPI text.
"""

from __future__ import annotations

from datetime import UTC, datetime

from conftest import AUTH, Clock, running

from deferred_broker.providers.base import TurnHandle, TurnStatus, Usage
from deferred_broker.states import JobState

# Argon list prices before 1 December 2026: $2.00 input per 1M tokens, Deferred 50% off.
NOVEMBER = datetime(2026, 11, 20, tzinfo=UTC).timestamp()
MILLION_INPUT = Usage(input_tokens=1_000_000)
ESTIMATE_FIELDS = {"partial_estimate_standard_usd", "partial_estimate_requested_tier_usd"}


class Stub:
    """A Google vendor whose create queues and whose fetches return ``answers`` in turn."""

    name = "google"
    tiers = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def __init__(self, answers: list[TurnStatus]) -> None:
        self.answers = list(answers)

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        return TurnHandle(f"v1_stub_{len(self.answers)}", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def fetch(self, vendor_id):
        return self.answers.pop(0)

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def report_and_schema(make_settings) -> tuple[dict, dict, list[dict]]:
    clock = Clock(NOVEMBER)
    stub = Stub(
        [
            # Served at Deferred, priced at the requested Standard tier: $2 estimated,
            # while the Deferred price in the same table is $1.
            TurnStatus(
                JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred"
            ),
            # No token counts: unconfirmed, amount unknown, adds nothing to the money.
            TurnStatus(JobState.COMPLETED, "completed", "out"),
        ]
    )
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": stub}, clock=clock) as (client, app):
        store = app.state.store
        job_ids = []
        for _ in range(2):
            body = {"provider": "google", "model": "gemini-4-argon", "tier": "standard"}
            response = await client.post("/jobs", json={"input": "x", **body}, headers=AUTH)
            assert response.status_code == 202, response.text
            job_ids.append(response.json()["id"])
            turn = store.latest_turn(job_ids[-1])
            store.update_turn(turn.id, next_poll_at=clock())
            await app.state.poller.run_once()
        report = (await client.get("/savings", headers=AUTH)).json()
        schema = (await client.get("/openapi.json", headers=AUTH)).json()
        turns = [
            (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()["turns"][0]
            for job_id in job_ids
        ]
    return report, schema, turns


async def test_the_unconfirmed_money_is_named_a_partial_estimate(make_settings):
    report, _, _ = await report_and_schema(make_settings)
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unknown_amount_turns"]) == (2, 1)
    assert set(row) >= ESTIMATE_FIELDS
    # The old names read as amounts owed; they are gone.
    assert not {"unconfirmed_standard_cost_usd", "unconfirmed_tier_cost_usd"} & set(row)
    # At the requested Standard tier's prices, not the $1 Deferred price the response names.
    assert row["partial_estimate_standard_usd"] == "2.000000"
    assert row["partial_estimate_requested_tier_usd"] == "2.000000"


async def test_the_savings_note_does_not_call_the_estimate_a_bound(make_settings):
    report, _, _ = await report_and_schema(make_settings)
    note = report["note"].lower()
    assert "lower bound" not in note
    assert "partial sum of estimates" in note
    assert "requested tier" in note


async def test_the_openapi_text_names_the_estimate(make_settings):
    _, schema, _ = await report_and_schema(make_settings)
    text = schema["paths"]["/savings"]["get"].get("description", "").lower()
    assert "lower bound" not in text
    assert "partial sum of estimates" in text
    assert "requested tier" in text


async def test_an_unconfirmed_turn_cost_carries_the_estimate_note(make_settings):
    _, _, (priced, uncounted) = await report_and_schema(make_settings)
    assert priced["billing"] == "unconfirmed"
    assert priced["cost"]["tier_cost_usd"] == "2.000000"
    note = priced["cost"]["note"]
    assert note is not None and "estimate at the requested tier's prices" in note
    # A turn without token counts keeps its own note: no amount, so no estimate.
    assert uncounted["cost"]["tier_cost_usd"] is None
    assert uncounted["cost"]["note"] == "token count unknown"
