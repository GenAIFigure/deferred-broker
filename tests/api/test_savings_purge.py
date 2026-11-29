"""GET /savings from the ledger: identical across a purge, per-day since, counted_from."""

from __future__ import annotations

import asyncio
import base64
import json

import httpx
from conftest import AUTH, START, running

from deferred_broker.api import iso
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.retention import DAY_SECONDS

SECRET = "whsec_" + base64.b64encode(b"test-receiver-key-0123456789abcd").decode()
ENDPOINTS = json.dumps({"https://hooks.example.com": SECRET})
DAY_START = START - START % DAY_SECONDS  # 2027-01-15T00:00:00Z


async def drive(app, clock, seconds: float, step: float = 300) -> None:
    for _ in range(int(seconds / step)):
        clock.advance(step)
        await app.state.poller.run_once()


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


def hooks(status: int) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(status)))


async def submit(client, headers: dict | None = None, **extra) -> dict:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h", **extra}
    response = await client.post("/jobs", json=body, headers={**AUTH, **(headers or {})})
    assert response.status_code == 202, response.text
    return response.json()


async def test_savings_identical_across_a_purge(make_settings, clock):
    settings = make_settings(BROKER_RETENTION_DAYS="2", BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS)
    async with running(settings, providers=fake(clock), clock=clock, webhook_client=hooks(200)) as (
        client,
        app,
    ):
        keyed = await submit(client, headers={"Idempotency-Key": "order-1"})
        hooked = await submit(client, tier="8h", webhook_url="https://hooks.example.com/in")
        await submit(client, tier="8h")
        tool = await submit(client, model="fake-tool", tier="soonest")
        await drive(app, clock, seconds=13 * 3600)
        await app.state.webhooks.run_once()
        # A multi-turn job: the tool turn waits for the caller, then a follow-up.
        multi = await submit(client, model="fake-tool", tier="soonest")
        await drive(app, clock, seconds=6 * RUN_FOR, step=30)
        result = {"after_turn": 1, "tool_results": [{"call_id": "call_fake_1", "output": "42"}]}
        url = f"/jobs/{multi['id']}/continue"
        assert (await client.post(url, json=result, headers=AUTH)).status_code == 202
        await drive(app, clock, seconds=6 * RUN_FOR, step=30)

        before = (await client.get("/savings", headers=AUTH)).json()
        assert sum(row["turns"] for row in before["totals"]) == 6
        assert sum(row["jobs"] for row in before["totals"]) == 5

        clock.advance(3 * DAY_SECONDS)
        purged = app.state.retention.purge_once()
        assert purged == 4  # every job except the one waiting in requires_action

        after = (await client.get("/savings", headers=AUTH)).json()
        assert after == before
        for job in (keyed, hooked, multi):
            gone = await client.get(f"/jobs/{job['id']}", headers=AUTH)
            assert gone.status_code == 404
        waiting = (await client.get(f"/jobs/{tool['id']}", headers=AUTH)).json()
        assert waiting["state"] == "requires_action"
        # The purged job's Idempotency-Key submits a new job.
        again = await submit(client, headers={"Idempotency-Key": "order-1"})
        assert again["id"] != keyed["id"]
        assert app.state.store.deliveries_for_job(hooked["id"]) == []


async def test_a_job_with_a_pending_webhook_survives_the_purge(make_settings, clock):
    settings = make_settings(BROKER_RETENTION_DAYS="2", BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS)
    async with running(settings, providers=fake(clock), clock=clock, webhook_client=hooks(500)) as (
        client,
        app,
    ):
        job = await submit(client, webhook_url="https://hooks.example.com/in")
        await drive(app, clock, seconds=3 * 3600)
        await app.state.webhooks.run_once()  # 500: the delivery stays pending
        (delivery,) = app.state.store.deliveries_for_job(job["id"])
        assert delivery.state == "pending"
        clock.advance(3 * DAY_SECONDS)
        assert app.state.retention.purge_once() == 0
        assert (await client.get(f"/jobs/{job['id']}", headers=AUTH)).status_code == 200


async def test_since_counts_whole_utc_days(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        await submit(client)
        await drive(app, clock, seconds=3 * 3600)
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["since"] is None and report["counted_from"] is None
        assert "frozen at the price in force when the turn finished" in report["note"]

        # Later the same day: the whole day still counts.
        later = iso(clock() + 60)
        same_day = (await client.get("/savings", params={"since": later}, headers=AUTH)).json()
        assert same_day["since"] == later
        assert same_day["counted_from"] == iso(DAY_START)
        assert same_day["totals"] == report["totals"]

        offset = "2027-01-15T23:30:00-02:00"  # 2027-01-16T01:30:00Z, the next UTC day
        next_day = (await client.get("/savings", params={"since": offset}, headers=AUTH)).json()
        assert next_day["since"] == "2027-01-16T01:30:00Z"
        assert next_day["counted_from"] == "2027-01-16T00:00:00Z"
        assert next_day["totals"] == []


async def test_lifespan_starts_and_stops_the_purge_task_only_when_on(make_settings, clock):
    from deferred_broker.app import create_app

    for env, expected in (({"BROKER_RETENTION_DAYS": "2"}, True), ({}, False)):
        app = create_app(
            make_settings(**env), providers=fake(clock), clock=clock, configure_logging=False
        )
        async with app.router.lifespan_context(app):
            names = {task.get_name() for task in asyncio.all_tasks()}
            assert ("retention" in names) is expected
            assert {"poller", "webhooks"} <= names
        names = {task.get_name() for task in asyncio.all_tasks()}
        assert "retention" not in names


async def test_continue_on_a_job_that_vanished_gives_404(make_settings, clock, monkeypatch):
    import sqlite3

    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        job = await submit(client, model="fake-tool", tier="soonest")
        await drive(app, clock, seconds=6 * RUN_FOR, step=30)
        url = f"/jobs/{job['id']}/continue"
        result = {"after_turn": 1, "tool_results": [{"call_id": "call_fake_1", "output": "42"}]}
        store = app.state.store

        def vanished(*args, **kwargs):
            raise sqlite3.IntegrityError("FOREIGN KEY constraint failed")

        monkeypatch.setattr(store, "insert_turn", vanished)
        response = await client.post(url, json=result, headers=AUTH)
        assert response.status_code == 404
        monkeypatch.setattr(store, "latest_turn", lambda job_id: None)
        response = await client.post(url, json=result, headers=AUTH)
        assert response.status_code == 404
