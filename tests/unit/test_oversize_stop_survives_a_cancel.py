"""A turn stopped for oversized answers stays stopped, with its limit, whatever a cancel does.

After OVERSIZE_STOP_AFTER oversized fetch answers in a row the turn is no longer
scheduled, and a restart with a higher BROKER_VENDOR_MAX_RESPONSE_BYTES polls it again.
That stop is the turn's state, not a note in its error text. Before, a cancel that
failed or was refused cleared the note, so the turn was left queued without a next poll
and without a stop, and a restart with a higher limit never polled it again.
"""

from __future__ import annotations

import json

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.poller import OVERSIZE_STOP_AFTER
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

KIB = 1024
OPENAI_BASE = "https://openai.test/v1"
SMALL = 64 * KIB
LARGE = 1024 * KIB
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")
COMPLETED = {**fixture("openai/get_completed.json"), "id": CREATED["id"]}


def big() -> httpx.Response:
    """In progress, 200 KiB: over the small limit, within the large one."""
    data = {**CREATED, "status": "in_progress", "pad": "x" * (200 * KIB)}
    return httpx.Response(200, content=json.dumps(data).encode())


def error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": f"status {status}"}})


class Vendor:
    """An OpenAI endpoint: a create answers queued; fetches and cancels take their next
    scripted answer, which may also be an exception to raise."""

    def __init__(self, fetches: list, cancels: list = ()) -> None:
        self.fetches = list(fetches)
        self.cancels = list(cancels)
        self.fetch_calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return httpx.Response(200, json=CREATED)
        if request.url.path.endswith("/cancel"):
            answer = self.cancels.pop(0)
        else:
            self.fetch_calls += 1
            answer = self.fetches.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def providers(vendor: Vendor, limit: int) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(
            SecretStr("sk-test-abcdefgh"),
            base_url=OPENAI_BASE,
            client=client,
            max_response_bytes=limit,
        )
    }


def settings_for(make_settings, limit: int):
    return make_settings(BROKER_FAKE_ENABLED="false", BROKER_VENDOR_MAX_RESPONSE_BYTES=str(limit))


async def poll_now(app, job_id: str) -> int:
    store: Store = app.state.store
    turn = store.latest_turn(job_id)
    store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


CANCELS = {
    "500": (lambda: error(500), 502),
    "404": (lambda: error(404), 409),
    "409": (lambda: error(409), 409),
    "oversized": (big, 502),
    "connection broke": (lambda: httpx.ReadError("connection reset"), 502),
}


@pytest.mark.parametrize("answer", list(CANCELS))
async def test_a_failed_cancel_keeps_the_stop_and_a_higher_limit_resumes(
    make_settings, clock, answer
):
    make, status = CANCELS[answer]
    vendor = Vendor([big() for _ in range(OVERSIZE_STOP_AFTER)], cancels=[make()])
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=providers(vendor, SMALL), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(OVERSIZE_STOP_AFTER):
            assert await poll_now(app, job_id) == 1
        assert store.latest_turn(job_id).next_poll_at is None

        cancel = await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)
        assert cancel.status_code == status, cancel.text
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED and turn.next_poll_at is None
        assert "polling stopped" in (turn.error or ""), turn.error

    vendor.fetches = [httpx.Response(200, json=COMPLETED)]
    settings = settings_for(make_settings, LARGE)
    async with running(settings, providers=providers(vendor, LARGE), clock=clock) as (client, app):
        store = app.state.store
        turn = store.latest_turn(job_id)
        assert turn.next_poll_at is not None and turn.next_poll_at <= clock()
        assert await app.state.poller.run_once() == 1
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed", view
    assert vendor.fetch_calls == OVERSIZE_STOP_AFTER + 1


async def test_a_restart_with_the_same_limit_after_a_failed_cancel_stays_stopped(
    make_settings, clock
):
    vendor = Vendor([big() for _ in range(OVERSIZE_STOP_AFTER)], cancels=[error(500)])
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=providers(vendor, SMALL), clock=clock) as (client, app):
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(OVERSIZE_STOP_AFTER):
            assert await poll_now(app, job_id) == 1
        assert (await client.post(f"/jobs/{job_id}/cancel", headers=AUTH)).status_code == 502
    async with running(settings, providers=providers(vendor, SMALL), clock=clock) as (_, app):
        clock.advance(86400)
        assert await app.state.poller.run_once() == 0
        turn = app.state.store.latest_turn(job_id)
        assert turn.next_poll_at is None and "polling stopped" in (turn.error or "")
    assert vendor.fetch_calls == OVERSIZE_STOP_AFTER
