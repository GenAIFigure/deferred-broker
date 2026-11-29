"""Turn detail shows the cost the savings ledger froze for the turn.

The ledger prices a turn once, when it finishes. Changing the operator price file and
restarting must not change the cost job detail and the turn history show for that
turn, so they keep agreeing with /savings.
"""

from __future__ import annotations

import json
from pathlib import Path

from conftest import AUTH, Clock, running

from deferred_broker.providers.base import TurnHandle, TurnStatus, Usage
from deferred_broker.states import JobState

MILLION_INPUT = Usage(input_tokens=1_000_000)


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


def operator_prices(tmp_path: Path, version: str, input_usd: str) -> str:
    """An operator file that prices gemini-4-argon at ``input_usd`` per 1M input tokens."""
    path = tmp_path / f"prices-{version}.json"
    entry = {
        "provider": "google",
        "model": "gemini-4-argon",
        "input_usd_per_mtok": input_usd,
        "cached_input_usd_per_mtok": "0.10",
        "output_usd_per_mtok": "10.00",
        "effective_from": None,
        "effective_until": None,
        "source_url": "contract test, schedule A",
        "checked_on": "2026-11-29",
    }
    path.write_text(json.dumps({"version": version, "models": [entry]}))
    return str(path)


def settings_with(make_settings, prices: str):
    return make_settings(BROKER_FAKE_ENABLED="false", BROKER_PRICE_FILE=prices)


async def views(client, job_id: str) -> tuple[dict, dict, dict]:
    detail = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
    history = (await client.get(f"/jobs/{job_id}/turns", headers=AUTH)).json()
    report = (await client.get("/savings", headers=AUTH)).json()
    return detail["turns"][0], history["turns"][0], report


async def test_turn_cost_stays_the_ledger_cost_after_an_operator_rate_change(
    make_settings, tmp_path
):
    clock = Clock()
    stub = Stub(
        TurnStatus(JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred")
    )
    first = settings_with(make_settings, operator_prices(tmp_path, "rates-a", "3.00"))
    async with running(first, providers={"google": stub}, clock=clock) as (client, app):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred"}
        response = await client.post("/jobs", json={"input": "x", **body}, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        turn, _, report = await views(client, job_id)
        assert turn["billing"] == "confirmed"
        assert (turn["cost"]["standard_cost_usd"], turn["cost"]["tier_cost_usd"]) == (
            "3.000000",
            "1.500000",
        )
        (row,) = report["totals"]
        assert (row["standard_cost_usd"], row["actual_cost_usd"]) == ("3.000000", "1.500000")

    # The operator changes the rate and restarts the broker.
    clock.advance(3600)
    second = settings_with(make_settings, operator_prices(tmp_path, "rates-b", "5.00"))
    async with running(second, providers={"google": stub}, clock=clock) as (client, app):
        detail, history, report = await views(client, job_id)
        (row,) = report["totals"]
        # The ledger keeps the price in force when the turn finished.
        assert (row["standard_cost_usd"], row["actual_cost_usd"]) == ("3.000000", "1.500000")
        for turn in (detail, history):
            assert turn["billing"] == "confirmed"
            assert turn["cost"]["standard_cost_usd"] == row["standard_cost_usd"]
            assert turn["cost"]["tier_cost_usd"] == row["actual_cost_usd"]
            assert turn["cost"]["savings_usd"] == row["savings_usd"]


async def test_a_running_turn_cost_is_labelled_as_an_estimate(make_settings, tmp_path):
    clock = Clock()
    stub = Stub(TurnStatus(JobState.IN_PROGRESS, "in_progress", usage=MILLION_INPUT))
    settings = settings_with(make_settings, operator_prices(tmp_path, "rates-a", "3.00"))
    async with running(settings, providers={"google": stub}, clock=clock) as (client, app):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred"}
        response = await client.post("/jobs", json={"input": "x", **body}, headers=AUTH)
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        turn, _, _ = await views(client, job_id)
        assert turn["state"] == "in_progress"
        assert turn["billing"] is None
        # Recalculated from the current price table: an estimate, not a ledger amount.
        assert turn["cost_basis"] == "estimate"
        assert turn["cost"]["tier_cost_usd"] == "1.500000"


async def test_a_finished_turn_cost_is_labelled_as_the_ledger_cost(make_settings, tmp_path):
    clock = Clock()
    stub = Stub(
        TurnStatus(JobState.COMPLETED, "completed", "out", MILLION_INPUT, vendor_tier="deferred")
    )
    settings = settings_with(make_settings, operator_prices(tmp_path, "rates-a", "3.00"))
    async with running(settings, providers={"google": stub}, clock=clock) as (client, app):
        body = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred"}
        response = await client.post("/jobs", json={"input": "x", **body}, headers=AUTH)
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        turn, history, _ = await views(client, job_id)
        assert turn["cost_basis"] == "ledger"
        assert history["cost_basis"] == "ledger"
