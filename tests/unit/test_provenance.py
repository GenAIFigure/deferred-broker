"""Vendor tier and usage provenance decide what the savings ledger confirms."""

from __future__ import annotations

from conftest import AUTH, fixture, running

from deferred_broker.pricing import (
    CONFIRMED,
    UNBILLED,
    UNCONFIRMED,
    USAGE_FINAL,
    USAGE_INTERIM,
    USAGE_PARTIAL,
    USAGE_UNBILLED,
    billing_class,
)
from deferred_broker.providers import google, openai
from deferred_broker.providers.base import ProviderError, TurnStatus, Usage
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState

USAGE = Usage(input_tokens=1000, cached_input_tokens=200, output_tokens=500)


class Scripted(FakeProvider):
    """Fake create; each fetch returns (or raises) the next scripted answer."""

    def __init__(self, clock, answers: list[TurnStatus | Exception]) -> None:
        super().__init__(speed=1, clock=clock)
        self.answers = list(answers)

    async def fetch(self, vendor_id: str) -> TurnStatus:
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer


async def _run(client, app, clock, tier: str = "2h") -> dict:
    body = {"provider": "fake", "model": "fake-ok", "input": "hello", "tier": tier}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    job_id = response.json()["id"]
    for _ in range(20):
        clock.advance(10_000)
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        if view["state"] not in ("queued", "in_progress"):
            return view
    raise AssertionError("job did not finish")


# Classification


def test_billing_class_rules():
    assert billing_class("openai", "2h", USAGE_FINAL, "default") == CONFIRMED
    assert billing_class("openai", "8h", USAGE_FINAL, "flex") == UNCONFIRMED
    assert billing_class("openai", "2h", USAGE_FINAL, None) == UNCONFIRMED
    assert billing_class("openai", "2h", USAGE_INTERIM, "default") == UNCONFIRMED
    assert billing_class("google", "deferred", USAGE_FINAL, "deferred") == CONFIRMED
    assert billing_class("google", "deferred", USAGE_PARTIAL, "deferred") == UNCONFIRMED
    assert billing_class("google", "deferred", USAGE_UNBILLED, "deferred") == UNBILLED
    # No documented response value for Google Standard: never confirmed.
    assert billing_class("google", "standard", USAGE_FINAL, "standard") == UNCONFIRMED
    assert billing_class("fake", "2h", USAGE_FINAL, "2h") == CONFIRMED
    # No recorded provenance: never confirmed money.
    assert billing_class("fake", "2h", None, "2h") == UNCONFIRMED
    assert billing_class("fake", "2h", None, None) == UNCONFIRMED


# Adapters


def test_openai_adapter_keeps_the_returned_service_tier():
    data = {**fixture("openai/get_completed.json"), "service_tier": "flex"}
    assert openai.parse_response(data).vendor_tier == "flex"
    assert openai.parse_response(fixture("openai/get_completed.json")).vendor_tier is None


def test_google_adapter_keeps_the_tier_and_tells_unbilled_failures_apart():
    completed = google.parse_interaction(fixture("google/get_completed.json"))
    assert completed.vendor_tier == "deferred"
    assert completed.usage_basis is None
    failed = google.parse_interaction(fixture("google/derived_get_failed_error.json"))
    assert failed.state is JobState.FAILED
    assert failed.usage_basis == USAGE_UNBILLED
    worked = {
        **fixture("google/derived_get_failed_error.json"),
        "steps": fixture("google/get_completed.json")["steps"],
        "usage": {"total_input_tokens": 27, "total_output_tokens": 41},
    }
    partial = google.parse_interaction(worked)
    assert partial.usage_basis == USAGE_PARTIAL


# Poller and ledger


async def test_interim_usage_then_local_poll_failure_is_unconfirmed(make_settings, clock):
    # Before the fix the turn was ledgered as a confirmed billed turn with savings.
    vendor = Scripted(
        clock,
        [
            TurnStatus(JobState.IN_PROGRESS, "in_progress", usage=USAGE, vendor_tier="2h"),
            ProviderError("vendor down", status_code=503),
        ],
    )
    settings = make_settings(BROKER_POLL_MAX_FETCH_FAILURES="1")
    async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
        view = await _run(client, app, clock)
        assert view["state"] == "failed"
        (turn,) = view["turns"]
        assert turn["usage"]["input_tokens"] == 1000
        assert turn["usage_basis"] == USAGE_INTERIM
        assert turn["billing"] == UNCONFIRMED
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["totals"] == []
        (row,) = report["unconfirmed"]
        assert (row["provider"], row["tier"], row["unconfirmed_turns"]) == ("fake", "2h", 1)
        assert row["unbilled_turns"] == 0
        assert row["partial_estimate_standard_usd"] == "0.002820"


async def test_vendor_tier_other_than_requested_is_unconfirmed(make_settings, clock, tmp_path):
    for served in ("standard", None):
        vendor = Scripted(
            clock,
            [TurnStatus(JobState.COMPLETED, "completed", "out", usage=USAGE, vendor_tier=served)],
        )
        settings = make_settings(BROKER_DB_PATH=str(tmp_path / f"{served}.sqlite"))
        async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
            view = await _run(client, app, clock)
            (turn,) = view["turns"]
            assert turn["vendor_tier"] == served
            assert turn["usage_basis"] == USAGE_FINAL
            assert turn["billing"] == UNCONFIRMED
            report = (await client.get("/savings", headers=AUTH)).json()
            assert report["totals"] == []
            assert report["unconfirmed"][0]["unconfirmed_turns"] == 1


async def test_unbilled_failure_counts_no_money(make_settings, clock):
    vendor = Scripted(
        clock,
        [
            TurnStatus(
                JobState.FAILED,
                "failed",
                usage=USAGE,
                error="x",
                vendor_tier="deferred",
                usage_basis=USAGE_UNBILLED,
            )
        ],
    )
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        view = await _run(client, app, clock, tier="deferred")
        assert view["turns"][0]["billing"] == UNBILLED
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["totals"] == []
        (row,) = report["unconfirmed"]
        assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (0, 1)
        assert row["partial_estimate_standard_usd"] == "0.000000"


async def test_terminal_usage_at_the_requested_tier_is_confirmed(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        view = await _run(client, app, clock)
        (turn,) = view["turns"]
        assert (turn["vendor_tier"], turn["usage_basis"], turn["billing"]) == (
            "2h",
            USAGE_FINAL,
            CONFIRMED,
        )
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["unconfirmed"] == []
        (row,) = report["totals"]
        # Shape of a totals row unchanged from 1.2.
        assert set(row) == {
            "provider",
            "tier",
            "jobs",
            "turns",
            "unpriced_turns",
            "tokens",
            "standard_cost_usd",
            "actual_cost_usd",
            "savings_usd",
        }
        assert (row["turns"], row["jobs"]) == (1, 1)
