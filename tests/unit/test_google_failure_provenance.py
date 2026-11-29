"""A failed Google interaction without a usage object keeps the adapter's billing
classification and is counted exactly once in the savings ledger."""

from __future__ import annotations

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import UNBILLED, UNCONFIRMED, USAGE_PARTIAL, USAGE_UNBILLED
from deferred_broker.providers import google
from deferred_broker.states import JobState
from deferred_broker.store import Store


def vendor(answer: dict) -> google.GoogleProvider:
    """The real adapter against a vendor that queues every create and answers ``answer``."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                200, json={"id": answer["id"], "status": "queued", "service_tier": "deferred"}
            )
        return httpx.Response(200, json=answer)

    return google.GoogleProvider(
        "project-1",
        google.StaticToken(SecretStr("token-1")),
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


def unledgered(store: Store) -> int:
    """Finished turns not in the savings ledger; each path ledgers its turn as it ends."""
    return int(
        store._conn.execute(
            "SELECT COUNT(*) FROM turns WHERE finished_at IS NOT NULL AND ledgered = 0"
        ).fetchone()[0]
    )


async def failed_job(make_settings, clock, answer: dict, tmp_path=None):
    env = {"BROKER_FAKE_ENABLED": "false"}
    if tmp_path is not None:
        env["BROKER_DB_PATH"] = str(tmp_path)
    settings = make_settings(**env)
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
        # The turn is in the ledger from the write that finished it.
        assert unledgered(store) == 0
        report = (await client.get("/savings", headers=AUTH)).json()
    return view, report


def test_the_adapter_classifies_the_failure_without_usage():
    status = google.parse_interaction(fixture("google/derived_get_failed_error.json"))
    assert status.state is JobState.FAILED
    assert status.usage is None
    assert status.usage_basis == USAGE_UNBILLED


async def test_a_failure_without_usage_is_counted_once_as_unbilled(make_settings, clock):
    answer = fixture("google/derived_get_failed_error.json")
    view, report = await failed_job(make_settings, clock, answer)
    (turn,) = view["turns"]
    assert turn["state"] == "failed"
    assert turn["usage"] is None
    assert (turn["usage_basis"], turn["billing"]) == (USAGE_UNBILLED, UNBILLED)
    assert turn["cost"]["tier_cost_usd"] == "0.000000"
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["provider"], row["tier"]) == ("google", "deferred")
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (0, 1)


async def test_a_failure_after_billed_steps_without_usage_is_counted_once_as_unconfirmed(
    make_settings, clock
):
    answer = {
        **fixture("google/derived_get_failed_error.json"),
        "steps": fixture("google/get_completed.json")["steps"],
    }
    view, report = await failed_job(make_settings, clock, answer)
    (turn,) = view["turns"]
    assert (turn["usage_basis"], turn["billing"]) == (USAGE_PARTIAL, UNCONFIRMED)
    # The billed amount is unknown: no money, not zero money.
    assert turn["cost"]["tier_cost_usd"] is None
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unbilled_turns"]) == (1, 0)
    assert row["partial_estimate_requested_tier_usd"] == "0.000000"


async def test_a_restart_and_a_purge_do_not_count_the_failure_again(make_settings, clock, tmp_path):
    path = tmp_path / "broker.sqlite"
    answer = fixture("google/derived_get_failed_error.json")
    await failed_job(make_settings, clock, answer, tmp_path=path)
    store = Store(str(path))
    try:
        assert unledgered(store) == 0
        clock.advance(400 * 86400)
        assert store.purge_finished(clock(), 100) == 1
        (entry,) = store.ledger_entries()
        assert (entry.unbilled_turns, entry.unconfirmed_turns, entry.turns) == (1, 0, 0)
    finally:
        store.close()
