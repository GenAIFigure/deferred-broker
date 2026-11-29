"""A create cancelled while it gets its credentials, before any request exists, started nothing.

With Google Application Default Credentials a create first takes the credentials lock and
may refresh the token; only then is the request built and sent. A request cancelled in
that wait (the client went away, the server is stopping) cannot have reached the vendor:
it is recorded as not sent at zero cost, a first create's Idempotency-Key is released, and
a continuation after it needs no accept_unknown_outcome. Before, it was recorded as an
unknown outcome.
"""

from __future__ import annotations

import asyncio
import importlib
import threading
import types

import httpx
import pytest
from conftest import AUTH, Clock, fixture, running

from deferred_broker.providers import google
from deferred_broker.states import JobState
from deferred_broker.store import Store

BODY = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred", "input": "x"}
FIRST = fixture("google/create_response.json")
SECOND = fixture("google/followup_response.json")
COMPLETED = fixture("google/get_completed.json")


class Credentials:
    """google-auth credentials whose refresh waits, in its worker thread, while ``hold``
    is set, until ``release`` is set."""

    def __init__(self) -> None:
        self.valid = True
        self.token = "ya29.test-token"
        self.hold = False
        self.refreshing = threading.Event()
        self.release = threading.Event()

    def refresh(self, request) -> None:
        if self.hold:
            self.refreshing.set()
            self.release.wait(10)
        self.valid = True


class Vendor:
    """Google interactions endpoint: records every create; fetches answer completed."""

    def __init__(self) -> None:
        self.creates = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            self.creates += 1
            answer = FIRST if self.creates == 1 else {**SECOND, "id": f"v1_turn{self.creates}"}
            return httpx.Response(200, json=answer)
        vendor_id = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, json={**COMPLETED, "id": vendor_id})


def adc_provider(monkeypatch, credentials: Credentials, vendor: Vendor) -> google.GoogleProvider:
    auth = types.SimpleNamespace(default=lambda scopes: (credentials, "project-1"))
    transport = types.SimpleNamespace(Request=lambda: object())
    modules = {"google.auth": auth, "google.auth.transport.requests": transport}
    monkeypatch.setattr(importlib, "import_module", lambda name: modules[name])
    tokens = google.AdcToken()
    monkeypatch.undo()
    return google.GoogleProvider(
        "project-1", tokens, client=httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    )


async def cancelled_while_refreshing(credentials: Credentials, call) -> None:
    credentials.valid, credentials.hold = False, True
    credentials.refreshing.clear()
    credentials.release.clear()
    task = asyncio.create_task(call)
    refreshing = asyncio.create_task(asyncio.to_thread(credentials.refreshing.wait, 10))
    await asyncio.wait({task, refreshing}, return_when=asyncio.FIRST_COMPLETED)
    if task.done():
        pytest.fail(f"answered before the credentials were refreshed: {task.result().text}")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    credentials.hold = False
    credentials.release.set()


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


async def test_a_first_create_cancelled_while_refreshing_credentials_was_not_sent(
    make_settings, monkeypatch
):
    clock = Clock()
    credentials = Credentials()
    vendor = Vendor()
    provider = adc_provider(monkeypatch, credentials, vendor)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": provider}, clock=clock) as (client, app):
        store: Store = app.state.store
        await cancelled_while_refreshing(
            credentials, client.post("/jobs", json=BODY, headers=keyed("k"))
        )
        (summary,) = store.list_jobs()
        job = store.get_job(summary.job.id)
        turn = store.latest_turn(job.id)
        assert (job.state, turn.state, turn.vendor_id) == (JobState.FAILED, JobState.FAILED, None)
        assert (turn.create_outcome, turn.usage_basis) == ("not_sent", "not_sent")
        assert "started nothing" in turn.error
        assert job.idempotency_key is None
        assert vendor.creates == 0

        again = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert again.status_code == 202, again.text
        assert again.json()["id"] != job.id


async def test_a_follow_up_cancelled_while_waiting_for_credentials_needs_no_consent(
    make_settings, monkeypatch
):
    """The follow-up waits for the credentials lock that a fetch's refresh holds."""
    clock = Clock()
    credentials = Credentials()
    vendor = Vendor()
    provider = adc_provider(monkeypatch, credentials, vendor)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": provider}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        assert await app.state.poller.run_once() == 1
        assert store.get_job(job_id).state is JobState.COMPLETED

        url = f"/jobs/{job_id}/continue"
        credentials.valid, credentials.hold = False, True
        credentials.refreshing.clear()
        credentials.release.clear()
        holder = asyncio.create_task(provider._tokens.token())
        await asyncio.to_thread(credentials.refreshing.wait, 10)
        task = asyncio.create_task(
            client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        )
        # Reserved, then waiting for the lock: nothing in between suspends.
        for _ in range(1000):
            if store.latest_turn(job_id).seq == 2 or task.done():
                break
            await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not task.done() and store.latest_turn(job_id).state is JobState.SUBMITTING
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        credentials.hold = False
        credentials.release.set()
        await holder

        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.create_outcome) == (2, JobState.FAILED, "not_sent")
        assert turn.error.startswith("turn 2 was not sent to the vendor, so it started nothing")
        again = await client.post(url, json={"after_turn": 2, "input": "x"}, headers=AUTH)
        assert again.status_code == 202, again.text
        assert vendor.creates == 2
