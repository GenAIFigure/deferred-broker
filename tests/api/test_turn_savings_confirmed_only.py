"""Turn views show savings only for confirmed turns.

/savings counts savings from confirmed turns only. An unconfirmed turn's cost is an
estimate at the requested tier's prices and a running turn is not counted yet, so job
detail and the turn history show their cost estimate with its note but no savings
(``savings_usd`` and ``savings_pct`` null). A confirmed turn keeps its savings, and an
unbilled turn keeps zero savings at zero cost.
"""

from __future__ import annotations

import json
from pathlib import Path

from conftest import AUTH, Clock, running

from deferred_broker.pricing import USAGE_UNBILLED
from deferred_broker.providers.base import TurnHandle, TurnStatus, Usage
from deferred_broker.states import JobState

MILLION_INPUT = Usage(input_tokens=1_000_000)
ESTIMATE_NOTE = "estimate at the requested tier's prices; the vendor has not confirmed this amount"


class Stub:
    """A Google vendor whose create queues and whose every fetch returns ``answer``."""

    name = "google"
    tiers = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def __init__(self, answer: TurnStatus) -> None:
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


def operator_prices(tmp_path: Path) -> str:
    """gemini-4-argon at $3 per 1M input tokens at all times; Deferred is 50% off."""
    path = tmp_path / "prices.json"
    entry = {
        "provider": "google",
        "model": "gemini-4-argon",
        "input_usd_per_mtok": "3.00",
        "cached_input_usd_per_mtok": "0.10",
        "output_usd_per_mtok": "10.00",
        "effective_from": None,
        "effective_until": None,
        "source_url": "contract test, schedule A",
        "checked_on": "2026-11-29",
    }
    path.write_text(json.dumps({"version": "rates-a", "models": [entry]}))
    return str(path)


async def turn_views(make_settings, tmp_path, answer: TurnStatus) -> tuple[dict, dict, dict]:
    """Job detail turn, turn history turn and /savings after one poll of a Deferred job."""
    clock = Clock()
    settings = make_settings(
        BROKER_FAKE_ENABLED="false", BROKER_PRICE_FILE=operator_prices(tmp_path)
    )
    async with running(settings, providers={"google": Stub(answer)}, clock=clock) as (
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
        detail = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()["turns"][0]
        history = (await client.get(f"/jobs/{job_id}/turns", headers=AUTH)).json()["turns"][0]
        report = (await client.get("/savings", headers=AUTH)).json()
    return detail, history, report


async def test_an_unconfirmed_turn_shows_its_estimate_without_savings(make_settings, tmp_path):
    # A discounted tier whose response names no vendor tier: unconfirmed.
    answer = TurnStatus(JobState.COMPLETED, "completed", "out", MILLION_INPUT)
    detail, history, report = await turn_views(make_settings, tmp_path, answer)
    assert report["totals"] == []
    for turn in (detail, history):
        assert turn["billing"] == "unconfirmed"
        cost = turn["cost"]
        # No savings: /savings does not count this turn as savings either.
        assert cost["savings_usd"] is None
        assert cost["savings_pct"] is None
        # The estimate stays, with its note.
        assert (cost["standard_cost_usd"], cost["tier_cost_usd"]) == ("3.000000", "1.500000")
        assert cost["note"] == ESTIMATE_NOTE


async def test_a_running_turn_shows_its_estimate_without_savings(make_settings, tmp_path):
    answer = TurnStatus(JobState.IN_PROGRESS, "in_progress", usage=MILLION_INPUT)
    detail, history, _ = await turn_views(make_settings, tmp_path, answer)
    for turn in (detail, history):
        assert turn["billing"] is None
        assert turn["cost"]["savings_usd"] is None
        assert turn["cost"]["savings_pct"] is None
        assert turn["cost"]["tier_cost_usd"] == "1.500000"
        assert turn["cost_basis"] == "estimate"


async def test_a_confirmed_turn_keeps_its_savings(make_settings, tmp_path):
    answer = TurnStatus(
        JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred"
    )
    detail, history, report = await turn_views(make_settings, tmp_path, answer)
    (row,) = report["totals"]
    for turn in (detail, history):
        assert turn["billing"] == "confirmed"
        assert turn["cost"]["savings_usd"] == row["savings_usd"] == "1.500000"
        assert turn["cost"]["savings_pct"] == 50.0


async def test_an_unbilled_turn_keeps_zero_savings(make_settings, tmp_path):
    answer = TurnStatus(
        JobState.FAILED,
        "failed",
        usage=MILLION_INPUT,
        error="x",
        vendor_tier="deferred",
        usage_basis=USAGE_UNBILLED,
    )
    detail, history, _ = await turn_views(make_settings, tmp_path, answer)
    for turn in (detail, history):
        assert turn["billing"] == "unbilled"
        assert turn["cost"]["tier_cost_usd"] == "0.000000"
        assert turn["cost"]["savings_usd"] == "0.000000"
