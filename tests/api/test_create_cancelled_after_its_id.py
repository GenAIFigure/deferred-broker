"""A request cancelled while it reads a create answer keeps the id the answer already named.

When the vendor's 2xx create answer has delivered a complete top-level id and the
request is then cancelled (the client went away, the server is stopping) before the
rest arrives, the vendor has accepted the turn under that id. The broker records the
turn with the id and polls it, as for a create answer it could not read, instead of an
unknown outcome without an id that leaves a billed vendor turn untracked. Cancelled
before the id is complete, the outcome stays unknown.
"""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker import api
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store

OPENAI_BASE = "https://openai.test/v1"
BODY = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
CREATED = fixture("openai/derived_create_queued.json")
COMPLETED = {**fixture("openai/get_completed.json"), "id": CREATED["id"]}
WITH_ID = b'{"id": "resp_cut", "object": "response", "status": "queued", "output": ['
WITHOUT_ID = b'{"object": "response", "status": "queued", "id": "resp_c'


class Stalls(httpx.AsyncByteStream):
    """Yields ``start``, then waits until the request is cancelled."""

    def __init__(self, start: bytes, sent: asyncio.Event) -> None:
        self.start = start
        self.sent = sent

    async def __aiter__(self):
        yield self.start
        self.sent.set()
        await asyncio.sleep(3600)
        yield b""


class StallsOnClose(httpx.AsyncByteStream):
    """Yields the whole ``body``, then waits when the response is closed."""

    def __init__(self, body: bytes, sent: asyncio.Event) -> None:
        self.body = body
        self.sent = sent

    async def __aiter__(self):
        yield self.body

    async def aclose(self) -> None:
        self.sent.set()
        await asyncio.sleep(3600)


class Vendor:
    """Creates answer with a stalled body while ``stall`` is set (or stall when the answer
    is closed, with ``stall_on_close``), else accepted; every fetch answers completed."""

    def __init__(self) -> None:
        self.stall: bytes | None = None
        self.stall_on_close = False
        self.pad = ""
        self.sent = asyncio.Event()
        self.created = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            self.created += 1
            if self.stall_on_close:
                body = json.dumps({**CREATED, "id": "resp_cut", "pad": self.pad}).encode()
                return httpx.Response(200, stream=StallsOnClose(body, self.sent))
            if self.stall is not None:
                return httpx.Response(200, stream=Stalls(self.stall, self.sent))
            return httpx.Response(200, content=json.dumps(CREATED).encode())
        vendor_id = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, json={**COMPLETED, "id": vendor_id})


def providers(vendor: Vendor, limit: int = 16 * 1024 * 1024) -> dict[str, OpenAIProvider]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(vendor))
    return {
        "openai": OpenAIProvider(
            SecretStr("sk-test-abcdefgh"),
            base_url=OPENAI_BASE,
            client=client,
            max_response_bytes=limit,
        )
    }


async def cancelled(vendor: Vendor, call) -> None:
    vendor.sent.clear()
    task = asyncio.create_task(call)
    sent = asyncio.create_task(vendor.sent.wait())
    await asyncio.wait({task, sent}, return_when=asyncio.FIRST_COMPLETED)
    if task.done():
        sent.cancel()
        pytest.fail(f"answered before the vendor's answer was read: {task.result().text}")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def keyed(key: str) -> dict[str, str]:
    return {**AUTH, "Idempotency-Key": key}


async def test_a_first_create_cancelled_after_its_id_keeps_the_id(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.stall = WITH_ID
        await cancelled(vendor, client.post("/jobs", json=BODY, headers=keyed("k")))
        (summary,) = store.list_jobs()
        job = store.get_job(summary.job.id)
        turn = store.latest_turn(job.id)
        assert (job.state, turn.state, turn.vendor_id) == (
            JobState.QUEUED,
            JobState.QUEUED,
            "resp_cut",
        )
        assert turn.next_poll_at is not None and turn.next_poll_at <= clock()
        assert "resp_cut" in job.last_error
        # The key stays with the job the vendor accepted.
        again = await client.post("/jobs", json=BODY, headers=keyed("k"))
        assert again.status_code == 200 and again.json()["id"] == job.id

        assert await app.state.poller.run_once() == 1
        assert store.get_job(job.id).state is JobState.COMPLETED
    assert vendor.created == 1


async def test_a_follow_up_cancelled_after_its_id_keeps_the_id(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        assert await app.state.poller.run_once() == 1
        assert store.get_job(job_id).state is JobState.COMPLETED

        vendor.stall = WITH_ID
        url = f"/jobs/{job_id}/continue"
        body = {"after_turn": 1, "input": "more"}
        await cancelled(vendor, client.post(url, json=body, headers=keyed("a")))
        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.vendor_id) == (2, JobState.QUEUED, "resp_cut")
        assert store.get_job(job_id).state is JobState.QUEUED
        replay = await client.post(url, json=body, headers=keyed("a"))
        assert replay.status_code == 200, replay.text
        assert replay.json()["continuation"]["seq"] == 2
    assert vendor.created == 2


async def test_a_create_cancelled_while_its_read_answer_is_closed_keeps_the_id(
    make_settings, clock
):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.stall_on_close = True
        await cancelled(vendor, client.post("/jobs", json=BODY, headers=AUTH))
        (summary,) = store.list_jobs()
        turn = store.latest_turn(summary.job.id)
        assert (turn.state, turn.vendor_id) == (JobState.QUEUED, "resp_cut")


async def test_a_create_cancelled_while_an_oversized_answer_is_closed_keeps_the_id(
    make_settings, clock
):
    """The answer is over the size limit, so the read stops at the limit and the id comes
    from its start; the request is cancelled while that answer is being closed."""
    vendor = Vendor()
    limit = 64 * 1024
    settings = make_settings(
        BROKER_FAKE_ENABLED="false", BROKER_VENDOR_MAX_RESPONSE_BYTES=str(limit)
    )
    async with running(settings, providers=providers(vendor, limit), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.stall_on_close, vendor.pad = True, "x" * (2 * limit)
        await cancelled(vendor, client.post("/jobs", json=BODY, headers=AUTH))
        (summary,) = store.list_jobs()
        turn = store.latest_turn(summary.job.id)
        assert (turn.state, turn.vendor_id) == (JobState.QUEUED, "resp_cut")


async def test_a_create_whose_time_limit_ends_after_its_id_keeps_the_id(
    make_settings, clock, monkeypatch
):
    """The broker's own limit on a create call cancels the read the same way."""
    monkeypatch.setattr(api, "CREATE_CALL_LIMIT_SECONDS", 0.05)
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.stall = WITH_ID
        answer = await client.post("/jobs", json=BODY, headers=AUTH)
        assert answer.status_code == 202, answer.text
        assert answer.json()["state"] == "queued"
        turn = store.latest_turn(answer.json()["id"])
        assert (turn.state, turn.vendor_id) == (JobState.QUEUED, "resp_cut")


async def test_a_create_cancelled_before_its_id_is_complete_stays_unknown(make_settings, clock):
    vendor = Vendor()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=providers(vendor), clock=clock) as (client, app):
        store: Store = app.state.store
        vendor.stall = WITHOUT_ID
        await cancelled(vendor, client.post("/jobs", json=BODY, headers=keyed("k")))
        (summary,) = store.list_jobs()
        turn = store.latest_turn(summary.job.id)
        assert (turn.state, turn.vendor_id) == (JobState.FAILED, None)
        assert "outcome unknown" in turn.error
