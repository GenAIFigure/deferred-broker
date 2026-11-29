"""A fetch answer that stays over BROKER_VENDOR_MAX_RESPONSE_BYTES stops automatic polling.

After ``OVERSIZE_STOP_AFTER`` oversized answers in a row the turn keeps its state and its
vendor id but is no longer scheduled; the turn and the job say why, name the setting and
the vendor id. A restart with a higher limit polls the turn again; a restart with the same
limit leaves it stopped. An answer that fits resets the count.
"""

from __future__ import annotations

import json

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.poller import OVERSIZE_STOP_AFTER
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

KIB = 1024
OPENAI_BASE = "https://openai.test/v1"
LIMIT_NAME = "BROKER_VENDOR_MAX_RESPONSE_BYTES"
SMALL = 64 * KIB
LARGE = 1024 * KIB
BODY = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "8h"}
VENDOR_ID = fixture("openai/derived_create_queued.json")["id"]


def running_answer(pad: int, status: str = "in_progress") -> httpx.Response:
    data = {**fixture("openai/derived_create_queued.json"), "status": status}
    return httpx.Response(200, content=json.dumps({**data, "pad": "x" * pad}).encode())


def big() -> httpx.Response:
    """In progress, 200 KiB: over the small limit, within the large one."""
    return running_answer(200 * KIB)


class Vendor:
    """An OpenAI endpoint: create answers queued, each fetch takes the next answer."""

    def __init__(self, fetches: list[httpx.Response]) -> None:
        self.fetches = fetches
        self.fetch_calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return httpx.Response(200, json=fixture("openai/derived_create_queued.json"))
        self.fetch_calls += 1
        return self.fetches.pop(0)


def provider(vendor: Vendor, limit: int) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(
            SecretStr("sk-test-abcdefgh"),
            base_url=OPENAI_BASE,
            client=client,
            max_response_bytes=limit,
        )
    }


def settings_for(make_settings, limit: int, **env: str):
    return make_settings(
        BROKER_FAKE_ENABLED="false", BROKER_VENDOR_MAX_RESPONSE_BYTES=str(limit), **env
    )


async def poll_now(app) -> int:
    store: Store = app.state.store
    for summary in store.list_jobs():
        turn = store.latest_turn(summary.job.id)
        if turn.state not in (JobState.COMPLETED, JobState.FAILED):
            store.update_turn(turn.id, next_poll_at=app.state.clock())
    return await app.state.poller.run_once()


async def stop_a_turn(make_settings, clock, vendor: Vendor) -> str:
    """Submit and fetch until polling stops; returns the job id."""
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=provider(vendor, SMALL), clock=clock) as (client, app):
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for count in range(1, OVERSIZE_STOP_AFTER):
            assert await poll_now(app) == 1
            view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
            assert view["state"] == "queued"
            assert f"oversized fetch {count} of {OVERSIZE_STOP_AFTER}" in view["last_error"]
            assert "still polling" in view["last_error"]
            assert app.state.store.latest_turn(job_id).next_poll_at is not None
        assert await poll_now(app) == 1
    return job_id


async def test_polling_stops_after_repeated_oversized_answers(make_settings, clock):
    vendor = Vendor([big() for _ in range(OVERSIZE_STOP_AFTER)])
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=provider(vendor, SMALL), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(OVERSIZE_STOP_AFTER):
            assert await poll_now(app) == 1
        turn = store.latest_turn(job_id)
        assert turn.state is JobState.QUEUED and turn.vendor_id == VENDOR_ID
        assert turn.next_poll_at is None and turn.fetch_failures == 0
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "queued"
        for text in (view["last_error"], view["turns"][-1]["error"]):
            assert text.startswith(f"{LIMIT_NAME}={SMALL}: polling stopped after")
            assert VENDOR_ID in text and "restart" in text
        # No further fetch, however much time passes.
        clock.advance(30 * 86400)
        assert await app.state.poller.run_once() == 0
        assert vendor.fetch_calls == OVERSIZE_STOP_AFTER


async def test_a_restart_with_the_same_limit_keeps_the_turn_stopped(make_settings, clock):
    vendor = Vendor([big() for _ in range(OVERSIZE_STOP_AFTER)])
    job_id = await stop_a_turn(make_settings, clock, vendor)
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=provider(vendor, SMALL), clock=clock) as (_client, app):
        clock.advance(86400)
        assert await app.state.poller.run_once() == 0
        turn = app.state.store.latest_turn(job_id)
        assert turn.next_poll_at is None and "polling stopped" in turn.error
    assert vendor.fetch_calls == OVERSIZE_STOP_AFTER


async def test_a_restart_with_a_higher_limit_resumes_polling(make_settings, clock):
    completed = fixture("openai/get_completed.json")
    vendor = Vendor([big() for _ in range(OVERSIZE_STOP_AFTER)])
    job_id = await stop_a_turn(make_settings, clock, vendor)
    vendor.fetches = [big(), httpx.Response(200, json={**completed, "id": VENDOR_ID})]
    settings = settings_for(make_settings, LARGE)
    async with running(settings, providers=provider(vendor, LARGE), clock=clock) as (client, app):
        store: Store = app.state.store
        turn = store.latest_turn(job_id)
        assert turn.next_poll_at is not None and turn.next_poll_at <= clock()
        assert turn.error is None and store.get_job(job_id).last_error is None
        # Due at once: the same answer now fits and is read.
        assert await app.state.poller.run_once() == 1
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "in_progress" and view["last_error"] is None
        assert await poll_now(app) == 1
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed"
    assert vendor.fetch_calls == OVERSIZE_STOP_AFTER + 2


async def test_an_answer_that_fits_resets_the_count(make_settings, clock):
    under = OVERSIZE_STOP_AFTER - 1
    # Still queued: the job's state does not change, so only the count reset clears it.
    fits = running_answer(1 * KIB, status="queued")
    vendor = Vendor([big() for _ in range(under)] + [fits] + [big() for _ in range(under)])
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=provider(vendor, SMALL), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(under):
            assert await poll_now(app) == 1
        assert await poll_now(app) == 1
        assert store.latest_turn(job_id).error is None
        assert store.get_job(job_id).last_error is None
        for _ in range(under):
            assert await poll_now(app) == 1
        turn = store.latest_turn(job_id)
        assert turn.next_poll_at is not None
        assert f"oversized fetch {under} of {OVERSIZE_STOP_AFTER}" in turn.error


async def test_an_inbound_poll_of_a_stopped_turn_fetches_once_and_stops_again(make_settings, clock):
    vendor = Vendor([big() for _ in range(OVERSIZE_STOP_AFTER + 1)])
    settings = settings_for(make_settings, SMALL)
    async with running(settings, providers=provider(vendor, SMALL), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(OVERSIZE_STOP_AFTER):
            assert await poll_now(app) == 1
        assert app.state.poller.request_poll(store.latest_turn(job_id))
        assert await app.state.poller.run_once() == 1
        turn = store.latest_turn(job_id)
        assert turn.next_poll_at is None and "polling stopped" in turn.error
    assert vendor.fetch_calls == OVERSIZE_STOP_AFTER + 1


async def test_other_fetch_failures_still_fail_the_turn(make_settings, clock):
    """Oversized answers do not shield a turn from failing fetches that follow them. An
    oversized answer is a 2xx, so it ends a failure run before it (see
    test_cancel_answers_count_apart.py); two failures in a row after it fail the turn."""
    vendor = Vendor([big(), httpx.Response(500), httpx.Response(500)])
    settings = settings_for(make_settings, SMALL, BROKER_POLL_MAX_FETCH_FAILURES="2")
    async with running(settings, providers=provider(vendor, SMALL), clock=clock) as (client, app):
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        for _ in range(3):
            assert await poll_now(app) == 1
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "failed"
        assert "BROKER_POLL_MAX_FETCH_FAILURES=2" in view["last_error"]
