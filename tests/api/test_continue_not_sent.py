"""A follow-up create that never left the broker is a definite outcome: not sent.

Google Application Default Credentials refresh before the request is built; when the
refresh fails, no HTTP request exists, so the vendor cannot have seen or billed the
turn. The attempt is recorded as not sent: failed, not billed, and a continuation after
it needs no acceptance of an unknown outcome. Before, it was recorded like a create
whose outcome is unknown.
"""

from __future__ import annotations

import importlib
import types

import httpx
from conftest import AUTH, Clock, fixture, running

from deferred_broker.providers import google
from deferred_broker.states import JobState
from deferred_broker.store import Store

BODY = {"provider": "google", "model": "gemini-4-argon", "tier": "deferred", "input": "x"}
FIRST = fixture("google/create_response.json")
SECOND = fixture("google/followup_response.json")
COMPLETED = fixture("google/get_completed.json")


class Credentials:
    """google-auth credentials whose refresh fails while ``broken`` is set."""

    def __init__(self) -> None:
        self.valid = True
        self.token = "ya29.test-token"
        self.broken = False

    def refresh(self, request) -> None:
        if self.broken:
            raise ValueError("invalid_grant")
        self.valid = True


class Vendor:
    """Google interactions endpoint: records every create; fetches answer completed."""

    def __init__(self) -> None:
        self.creates: list[dict] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            self.creates.append(request.read().decode())
            answer = (
                FIRST if len(self.creates) == 1 else {**SECOND, "id": f"v1_turn{len(self.creates)}"}
            )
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


async def drive(app, clock: Clock, job_id: str) -> None:
    store: Store = app.state.store
    for _ in range(3):
        turn = store.latest_turn(job_id)
        if turn.state is not JobState.QUEUED and turn.state is not JobState.IN_PROGRESS:
            return
        store.update_turn(turn.id, next_poll_at=clock())
        await app.state.poller.run_once()


async def test_a_follow_up_that_could_not_be_sent_needs_no_consent(make_settings, monkeypatch):
    clock = Clock()
    credentials = Credentials()
    vendor = Vendor()
    provider = adc_provider(monkeypatch, credentials, vendor)
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": provider}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        await drive(app, clock, job_id)
        assert store.get_job(job_id).state is JobState.COMPLETED
        url = f"/jobs/{job_id}/continue"

        credentials.valid, credentials.broken = False, True
        failed = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert failed.status_code == 502, failed.text
        assert len(vendor.creates) == 1  # nothing reached the vendor
        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.vendor_id) == (2, JobState.FAILED, None)
        assert turn.error.startswith("turn 2 was not sent to the vendor, so it started nothing")
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["turns"][-1]["billing"] == "unbilled"

        credentials.broken = False
        again = await client.post(url, json={"after_turn": 2, "input": "more"}, headers=AUTH)
        assert again.status_code == 202, again.text
        assert len(vendor.creates) == 2
