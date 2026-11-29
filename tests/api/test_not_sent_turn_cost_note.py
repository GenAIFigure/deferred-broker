"""A turn whose create never left the broker reads as not sent, not as a vendor rule.

Such a turn is not billed because the vendor never saw it, not because the vendor
documents its outcome as not billed. Job detail says so in the cost note and the usage
basis; the savings ledger still counts it under ``unbilled_turns`` at zero cost. A
failure the vendor documents as not billed keeps its own wording.
"""

from __future__ import annotations

from datetime import UTC, datetime

from conftest import AUTH, Clock, running

from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus, Usage
from deferred_broker.states import JobState

NOVEMBER = datetime(2026, 11, 20, tzinfo=UTC).timestamp()
NOT_SENT_NOTE = "not sent to the vendor, so not billed"
VENDOR_NOTE = "not billed: the vendor documents this outcome as not billed"
BODY = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred", "input": "x"}


def not_sent() -> ProviderError:
    return ProviderError("token refresh failed; nothing was sent to the vendor", not_sent=True)


class Stub:
    """A Google vendor: the create named in ``fail_on`` fails before it is sent."""

    name = "google"
    tiers = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def __init__(self, fail_on: str, answer: TurnStatus | None = None) -> None:
        self.fail_on = fail_on
        self.answer = answer or TurnStatus(
            JobState.COMPLETED, "completed", "out", Usage(1000, 0, 0, 0, 10), vendor_tier="deferred"
        )

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        if self.fail_on == "submit":
            raise not_sent()
        return TurnHandle("v1_first", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        raise not_sent()

    async def fetch(self, vendor_id):
        return self.answer

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


def assert_not_sent(turn: dict) -> None:
    assert turn["state"] == "failed"
    assert turn["billing"] == "unbilled"
    assert turn["cost"]["note"] == NOT_SENT_NOTE
    assert turn["usage_basis"] == "not_sent"
    assert turn["cost"]["tier_cost_usd"] == "0.000000"


async def test_a_follow_up_that_was_never_sent_reads_as_not_sent(make_settings):
    clock = Clock(NOVEMBER)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": Stub("continue")}, clock=clock) as (
        client,
        app,
    ):
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        url = f"/jobs/{job_id}/continue"
        failed = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert failed.status_code >= 400, failed.text
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    first, second = view["turns"]
    assert first["billing"] == "confirmed"
    assert_not_sent(second)
    (row,) = report["unconfirmed"]
    assert (row["unbilled_turns"], row["unconfirmed_turns"]) == (1, 0)


async def test_a_first_create_that_was_never_sent_reads_as_not_sent(make_settings):
    clock = Clock(NOVEMBER)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": Stub("submit")}, clock=clock) as (
        client,
        app,
    ):
        response = await client.post("/jobs", json=BODY, headers=AUTH)
        assert response.status_code >= 400, response.text
        (summary,) = app.state.store.list_jobs()
        view = (await client.get(f"/jobs/{summary.job.id}", headers=AUTH)).json()
    (turn,) = view["turns"]
    assert_not_sent(turn)


async def test_a_vendor_documented_unbilled_failure_keeps_the_vendor_wording(make_settings):
    clock = Clock(NOVEMBER)
    answer = TurnStatus(
        JobState.FAILED, "failed", vendor_tier="deferred", error="x", usage_basis="unbilled"
    )
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": Stub("none", answer)}, clock=clock) as (
        client,
        app,
    ):
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
    (turn,) = view["turns"]
    assert (turn["billing"], turn["usage_basis"]) == ("unbilled", "unbilled")
    assert turn["cost"]["note"] == VENDOR_NOTE
