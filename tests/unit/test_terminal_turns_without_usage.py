"""Every finished turn counts in the savings ledger exactly once, whatever the provider.

A turn without usage is unbilled when the adapter says the vendor does not bill it,
and otherwise unconfirmed without money: the turn is counted, its amount is unknown.
"""

from __future__ import annotations

from conftest import AUTH, fixture, running

from deferred_broker.pricing import UNCONFIRMED, USAGE_UNCOUNTED
from deferred_broker.providers import openai
from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store


class Stub:
    """A vendor whose create queues and whose every fetch returns or raises ``answer``."""

    supports_followups = True
    time_scale = 1.0

    def __init__(self, name: str, tiers: tuple[str, ...], answer) -> None:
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
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


def unledgered(store: Store) -> int:
    """Finished turns not in the savings ledger; each path ledgers its turn as it ends."""
    return int(
        store._conn.execute(
            "SELECT COUNT(*) FROM turns WHERE finished_at IS NOT NULL AND ledgered = 0"
        ).fetchone()[0]
    )


async def finished(settings, clock, stub: Stub, body: dict) -> tuple[dict, dict, int]:
    """Submit, poll once, and return job detail, /savings and the unledgered count."""
    async with running(settings, providers={stub.name: stub}, clock=clock) as (client, app):
        response = await client.post("/jobs", json={"input": "hello", **body}, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        store = app.state.store
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        again = unledgered(store)
        report = (await client.get("/savings", headers=AUTH)).json()
    return view, report, again


def assert_one_unconfirmed_turn_without_money(report: dict) -> None:
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)
    assert row["partial_estimate_standard_usd"] == "0.000000"
    assert row["partial_estimate_requested_tier_usd"] == "0.000000"


async def test_an_openai_failure_without_usage_is_counted_once_as_unconfirmed(make_settings, clock):
    status = openai.parse_response(fixture("openai/derived_get_failed.json"))
    assert (status.state, status.usage) == (JobState.FAILED, None)
    stub = Stub("openai", ("soonest", "2h", "8h"), status)
    body = {"provider": "openai", "model": "gpt-6-luna", "tier": "2h"}
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    view, report, again = await finished(settings, clock, stub, body)
    (turn,) = view["turns"]
    assert turn["state"] == "failed"
    assert (turn["usage"], turn["usage_basis"], turn["billing"]) == (
        None,
        USAGE_UNCOUNTED,
        UNCONFIRMED,
    )
    assert turn["cost"]["tier_cost_usd"] is None  # unknown, not zero
    assert again == 0
    assert_one_unconfirmed_turn_without_money(report)


async def test_a_local_polling_failure_without_usage_is_counted_once(make_settings, clock):
    stub = Stub("fake", ("2h",), ProviderError("vendor down", status_code=503))
    settings = make_settings(BROKER_POLL_MAX_FETCH_FAILURES="1")
    body = {"provider": "fake", "model": "fake-ok", "tier": "2h"}
    view, report, again = await finished(settings, clock, stub, body)
    (turn,) = view["turns"]
    assert turn["state"] == "failed" and turn["usage"] is None
    assert turn["billing"] == UNCONFIRMED
    assert again == 0
    assert_one_unconfirmed_turn_without_money(report)


async def test_a_cancelled_turn_without_usage_is_counted_once(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-ok", "input": "x", "tier": "2h"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        clock.advance(RUN_FOR / 2)
        await app.state.poller.run_once()
        cancelled = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancelled.status_code == 200, cancelled.text
        assert cancelled.json()["state"] == "cancelled"
        assert unledgered(app.state.store) == 0
        report = (await client.get("/savings", headers=AUTH)).json()
    assert_one_unconfirmed_turn_without_money(report)
