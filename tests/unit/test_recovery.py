"""A stop between related writes: atomic recording and the startup reconciliation."""

import contextlib
import json
import logging

from conftest import AUTH, Clock, running
from test_webhooks import hook_settings

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

HOOK = "https://hooks.example.com/b"


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


async def submit(client, model="fake-ok", webhook=True):
    body = {"provider": "fake", "model": model, "input": "hello", "tier": "soonest"}
    if webhook:
        body["webhook_url"] = HOOK
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


def fail_once(monkeypatch, store: Store) -> None:
    """Make the next job state write raise, as a stop right before it would."""
    original = store.set_job_state
    calls = {"n": 0}

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("stopped before the job write")
        return original(*args, **kwargs)

    monkeypatch.setattr(store, "set_job_state", flaky)


async def test_apply_writes_turn_job_and_webhook_together(make_settings, monkeypatch):
    clock = Clock()
    async with running(hook_settings(make_settings), providers=fake(clock), clock=clock) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = await submit(client)
        fail_once(monkeypatch, store)
        clock.advance(400)  # past the fake run time: the next fetch says completed
        await app.state.poller.run_once()
        # The failed job write rolled the turn write back: nothing half done.
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED
        assert store.get_job(job_id).state is JobState.QUEUED
        assert store.deliveries_for_job(job_id) == []
        # The guard pushed the next poll out by the cap; after it, both are recorded.
        assert turn.next_poll_at >= clock() + 900
        clock.advance(901)
        await app.state.poller.run_once()
        assert store.latest_turn(job_id).state is JobState.COMPLETED
        assert store.get_job(job_id).state is JobState.COMPLETED
        assert [d.event_type for d in store.deliveries_for_job(job_id)] == ["job.completed"]


async def write_turn_without_job(make_settings, monkeypatch, clock, model, webhook=True):
    """Leave a finished turn on an active job, as a non-atomic writer stopped midway would."""
    settings = hook_settings(make_settings)
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client, model=model, webhook=webhook)
        # Without the transaction the turn write commits on its own, as before v1.1.
        monkeypatch.setattr(store, "transaction", contextlib.nullcontext)
        fail_once(monkeypatch, store)
        clock.advance(400)
        await app.state.poller.run_once()
        assert store.latest_turn(job_id).state in (JobState.FAILED, JobState.COMPLETED)
        assert store.get_job(job_id).state is JobState.QUEUED
        assert store.deliveries_for_job(job_id) == []
    return settings, job_id


async def test_restart_mirrors_a_finished_turn_and_queues_the_webhook(
    make_settings, monkeypatch, caplog
):
    clock = Clock()
    settings, job_id = await write_turn_without_job(make_settings, monkeypatch, clock, "fake-fail")
    with caplog.at_level(logging.WARNING, logger="deferred_broker.poller"):
        async with running(settings, providers=fake(clock), clock=clock) as (client, app):
            view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
            assert view["state"] == "failed"
            assert view["last_error"] == view["turns"][0]["error"] is not None
            [delivery] = app.state.store.deliveries_for_job(job_id)
            payload = json.loads(delivery.payload)
            assert payload["type"] == "job.failed" and payload["state"] == "failed"
            assert payload["summary"]["error"] == view["last_error"]
    records = [r for r in caplog.records if "state mirrored" in r.getMessage()]
    assert [r.jobs for r in records] == [1]


async def test_restart_mirrors_without_webhook_when_none_was_asked(make_settings, monkeypatch):
    clock = Clock()
    settings, job_id = await write_turn_without_job(
        make_settings, monkeypatch, clock, "fake-ok", webhook=False
    )
    async with running(settings, providers=fake(clock), clock=clock) as (_client, app):
        assert app.state.store.get_job(job_id).state is JobState.COMPLETED
        assert app.state.store.deliveries_for_job(job_id) == []
        # A second start finds nothing left to repair.
        assert app.state.poller.reconcile() == 0


async def test_restart_leaves_consistent_active_jobs_alone(make_settings):
    clock = Clock()
    settings = hook_settings(make_settings)
    async with running(settings, providers=fake(clock), clock=clock) as (client, _app):
        job_id = await submit(client)
    async with running(settings, providers=fake(clock), clock=clock) as (_client, app):
        assert app.state.store.get_job(job_id).state is JobState.QUEUED
        assert app.state.store.latest_turn(job_id).state is JobState.QUEUED
        assert app.state.store.deliveries_for_job(job_id) == []
