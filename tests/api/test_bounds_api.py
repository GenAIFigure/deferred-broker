"""Response-side bounds through the app: job detail shows a bounded slice
of the history with paged endpoints for the rest, tool declarations are bounded at
submit, an oversized vendor answer keeps the turn, and long inbound ids stay small."""

from __future__ import annotations

import base64
import json

import httpx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.api import JOB_VIEW_DELIVERIES, JOB_VIEW_TURNS, PAGE_LIMIT_MAX
from deferred_broker.app import build_providers
from deferred_broker.inbound import SEEN_ID_MAX_CHARS
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import Delivery, Store
from deferred_broker.tool_policy import TOOLS_MAX_BYTES, TOOLS_MAX_DEPTH
from deferred_broker.webhooks import sign

BASE = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
HOOK_KEY = "whsec_" + base64.b64encode(b"bounds-receiver-key-0123456789ab").decode()
ENDPOINTS = json.dumps({"https://hooks.example.com": HOOK_KEY})
OPENAI_BASE = "https://openai.test/v1"
KIB = 1024


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


def nested(depth: int) -> dict:
    node: dict = {}
    for _ in range(depth - 1):
        node = {"a": node}
    return node


def seed_history(store: Store, job_id: str, turns: int, deliveries: int, now: float) -> None:
    """Add finished turns 2..turns and delivered callbacks to a submitted job."""
    with store.transaction():
        first = store.latest_turn(job_id)
        store.update_turn(first.id, state=JobState.COMPLETED, finished_at=now)
        for seq in range(2, turns + 1):
            turn = store.insert_turn(job_id, seq, 0.0, now)
            store.update_turn(
                turn.id,
                state=JobState.COMPLETED,
                vendor_id=f"v{seq}",
                output_text=f"out {seq}",
                finished_at=now + seq,
            )
        for n in range(1, deliveries + 1):
            store.insert_delivery(
                Delivery(
                    id=f"msg_{n:04d}",
                    job_id=job_id,
                    event_type="job.completed",
                    payload="p" * 100,
                    state="delivered",
                    attempts=1,
                    next_attempt_at=now,
                    created_at=now + n,
                    last_status=200,
                    last_error=None,
                    delivered_at=now + n,
                )
            )


# Job detail


async def test_job_detail_shows_the_latest_turns_and_deliveries_with_totals(make_settings, clock):
    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS)
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        body = {**BASE, "webhook_url": "https://hooks.example.com/cb"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        store: Store = app.state.store
        store._conn.execute("DELETE FROM deliveries")
        seed_history(store, job_id, 45, 33, clock())
        store.update_turn(store.latest_turn(job_id).id, overdue=True)

        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        # Pre-fix: every turn and delivery (500 and 500 in the repro, 9.8 MiB).
        assert [t["seq"] for t in view["turns"]] == list(range(46 - JOB_VIEW_TURNS, 46))
        assert view["turn_count"] == 45
        assert view["overdue"] is True
        hook = view["webhook"]
        assert hook["delivery_count"] == 33
        assert [d["id"] for d in hook["deliveries"]] == [
            f"msg_{n:04d}" for n in range(34 - JOB_VIEW_DELIVERIES, 34)
        ]
        assert set(hook["deliveries"][0]) == {
            "id",
            "event_type",
            "state",
            "attempts",
            "last_status",
            "last_error",
            "delivered_at",
        }


async def test_turn_pages_walk_the_whole_history(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        job_id = (await client.post("/jobs", json=BASE, headers=AUTH)).json()["id"]
        seed_history(app.state.store, job_id, 45, 0, clock())
        seen: list[int] = []
        after = 0
        while after is not None:
            page = (
                await client.get(
                    f"/jobs/{job_id}/turns", params={"after_seq": after, "limit": 20}, headers=AUTH
                )
            ).json()
            seen += [t["seq"] for t in page["turns"]]
            after = page["next_after_seq"]
        assert seen == list(range(1, 46))
        detail = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        last = (await client.get(f"/jobs/{job_id}/turns?after_seq=44", headers=AUTH)).json()
        assert last == {"turns": [detail["turns"][-1]], "next_after_seq": None}

        assert (await client.get("/jobs/job_nope/turns", headers=AUTH)).status_code == 404
        for bad in ({"limit": PAGE_LIMIT_MAX + 1}, {"limit": 0}, {"after_seq": -1}):
            response = await client.get(f"/jobs/{job_id}/turns", params=bad, headers=AUTH)
            assert response.status_code == 422
        unauthenticated = await client.get(f"/jobs/{job_id}/turns")
        assert unauthenticated.status_code == 401


async def test_delivery_pages_walk_every_delivery(make_settings, clock):
    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS)
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        body = {**BASE, "webhook_url": "https://hooks.example.com/cb"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        app.state.store._conn.execute("DELETE FROM deliveries")
        seed_history(app.state.store, job_id, 1, 33, clock())
        seen: list[str] = []
        cursor = None
        while True:
            params = {"limit": 10, **({"cursor": cursor} if cursor else {})}
            page = (
                await client.get(f"/jobs/{job_id}/deliveries", params=params, headers=AUTH)
            ).json()
            seen += [d["id"] for d in page["deliveries"]]
            cursor = page["next_cursor"]
            if cursor is None:
                break
        assert seen == [f"msg_{n:04d}" for n in range(1, 34)]
        bad = await client.get(f"/jobs/{job_id}/deliveries?cursor=nope", headers=AUTH)
        assert bad.status_code == 422
        assert (await client.get("/jobs/job_nope/deliveries", headers=AUTH)).status_code == 404


async def test_the_job_list_keeps_its_shape_with_tools(make_settings, clock):
    tools = [{"type": "function", "name": "f", "parameters": {"type": "object"}}]
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        await client.post("/jobs", json={**BASE, "tools": tools}, headers=AUTH)
        [item] = (await client.get("/jobs", headers=AUTH)).json()["jobs"]
        assert set(item) == {
            "id",
            "provider",
            "model",
            "tier",
            "state",
            "overdue",
            "deadline",
            "deadline_missed",
            "created_at",
            "updated_at",
            "metadata",
            "last_error",
            "turns",
        }


# Tool declarations at submit


async def test_deep_tool_declarations_are_refused_before_anything_is_stored(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        # Pre-fix: depth 300 was stored and started, then every read of the job failed
        # (PydanticSerializationError); from about 700 the insert raised RecursionError.
        for depth in (TOOLS_MAX_DEPTH + 1, 300, 5000):
            tool = {"type": "function", "name": "f", "x": nested(depth - 1)}
            response = await client.post("/jobs", json={**BASE, "tools": [tool]}, headers=AUTH)
            assert response.status_code == 422, response.text
            assert f"{TOOLS_MAX_DEPTH} levels" in response.json()["detail"]
        assert app.state.store.list_jobs() == []

        ok = {"type": "function", "name": "f", "x": nested(TOOLS_MAX_DEPTH - 1)}
        created = await client.post("/jobs", json={**BASE, "tools": [ok]}, headers=AUTH)
        assert created.status_code == 202
        view = await client.get(f"/jobs/{created.json()['id']}", headers=AUTH)
        assert view.status_code == 200 and view.json()["tools"] == [ok]


async def test_deep_vendor_options_are_refused(make_settings, clock):
    def vendor(request: httpx.Request) -> httpx.Response:
        raise AssertionError("nothing may reach the vendor")

    provider = OpenAIProvider(
        SecretStr("sk-test-abcdefgh"),
        base_url=OPENAI_BASE,
        client=httpx.AsyncClient(transport=httpx.MockTransport(vendor)),
    )
    body = {
        "provider": "openai",
        "model": "gpt-6.2-astra",
        "input": "hi",
        "tier": "8h",
        "vendor_options": {"text": {"format": nested(TOOLS_MAX_DEPTH)}},
    }
    async with running(make_settings(), providers={"openai": provider}, clock=clock) as (
        client,
        app,
    ):
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422, response.text
        assert "vendor_options.text" in response.json()["detail"]
        assert app.state.store.list_jobs() == []


async def test_tool_declarations_over_the_size_limit_are_refused(make_settings, clock):
    settings = make_settings(BROKER_MAX_BODY_BYTES=str(2 * 1024 * 1024))
    big = {"type": "function", "name": "f", "description": "d" * (TOOLS_MAX_BYTES + 1)}
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        response = await client.post("/jobs", json={**BASE, "tools": [big]}, headers=AUTH)
        assert response.status_code == 422
        assert str(TOOLS_MAX_BYTES) in response.json()["detail"]
        assert app.state.store.list_jobs() == []
        small = {**big, "description": "d" * (TOOLS_MAX_BYTES - 200)}
        response = await client.post("/jobs", json={**BASE, "tools": [small]}, headers=AUTH)
        assert response.status_code == 202


# Oversized vendor answers


class Vendor:
    """An OpenAI endpoint: create answers queued, fetches answer what ``fetches`` holds."""

    def __init__(self, fetches: list[httpx.Response], create: httpx.Response | None = None):
        self.fetches = fetches
        self.create = create
        self.fetch_calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/responses"):
            return self.create or httpx.Response(
                200, json=fixture("openai/derived_create_queued.json")
            )
        self.fetch_calls += 1
        return self.fetches.pop(0)


def big_answer(size: int, *, leading_id: str | None = None) -> httpx.Response:
    head = {"id": leading_id} if leading_id else {}
    body = json.dumps({**head, "status": "in_progress", "pad": "x" * size}).encode()
    return httpx.Response(200, content=body)


async def test_an_oversized_fetch_keeps_the_turn_until_it_fits(make_settings, clock):
    completed = fixture("openai/get_completed.json")
    vendor = Vendor(
        [big_answer(200 * KIB) for _ in range(4)] + [httpx.Response(200, json=completed)]
    )
    provider = OpenAIProvider(
        SecretStr("sk-test-abcdefgh"),
        base_url=OPENAI_BASE,
        client=httpx.AsyncClient(transport=httpx.MockTransport(vendor)),
        max_response_bytes=64 * KIB,
    )
    settings = make_settings(BROKER_POLL_MAX_FETCH_FAILURES="2", BROKER_FAKE_ENABLED="false")
    body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "8h"}
    async with running(settings, providers={"openai": provider}, clock=clock) as (client, app):
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        store: Store = app.state.store
        for _ in range(4):
            store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
            assert await app.state.poller.run_once() == 1
            view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
            # Four oversized answers with a failure limit of 2: the turn is still polled.
            assert view["state"] == "queued", view["last_error"]
            assert "BROKER_VENDOR_MAX_RESPONSE_BYTES" in view["last_error"]
            assert "still polling" in view["last_error"]
        assert store.latest_turn(job_id).fetch_failures == 0
        store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock())
        assert await app.state.poller.run_once() == 1
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed" and view["last_error"] is None
        assert vendor.fetch_calls == 5


async def test_an_oversized_create_answer_with_a_leading_id_is_tracked(make_settings, clock):
    completed = fixture("openai/get_completed.json")
    vendor = Vendor(
        [httpx.Response(200, json={**completed, "id": "resp_big"})],
        create=big_answer(200 * KIB, leading_id="resp_big"),
    )
    provider = OpenAIProvider(
        SecretStr("sk-test-abcdefgh"),
        base_url=OPENAI_BASE,
        client=httpx.AsyncClient(transport=httpx.MockTransport(vendor)),
        max_response_bytes=64 * KIB,
    )
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "8h"}
    async with running(settings, providers={"openai": provider}, clock=clock) as (client, app):
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        turn = app.state.store.latest_turn(job_id)
        assert turn.vendor_id == "resp_big" and turn.state is JobState.QUEUED
        assert await app.state.poller.run_once() == 1
        assert (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()["state"] == "completed"


def test_the_configured_limit_reaches_the_adapters(make_settings):
    settings = make_settings(
        OPENAI_API_KEY="sk-test-abcdefgh",
        GOOGLE_PROJECT_ID="p",
        GOOGLE_ACCESS_TOKEN="tok-abcdefgh",
        BROKER_VENDOR_MAX_RESPONSE_BYTES=str(128 * KIB),
    )
    providers = build_providers(settings)
    assert providers["openai"]._max_bytes == 128 * KIB  # type: ignore[attr-defined]
    assert providers["google"]._max_bytes == 128 * KIB  # type: ignore[attr-defined]


# Long inbound webhook ids


SECRET = "whsec_" + base64.b64encode(b"inbound-secret-bytes-0123456789").decode()


async def test_a_long_webhook_id_is_kept_as_a_digest_and_still_deduplicated(make_settings, clock):
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET)
    long_id = "wh_" + "x" * 4000
    # Not a response event: a response event that matches no turn is not kept as seen,
    # so a repeat of it is handled again instead of being a duplicate.
    body = json.dumps({"type": "batch.completed", "data": {"id": "batch_none"}}).encode()
    stamp = int(clock())
    headers = {
        "webhook-id": long_id,
        "webhook-timestamp": str(stamp),
        "webhook-signature": sign(SECRET, long_id, stamp, body),
        "content-type": "application/json",
    }
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        first = await client.post("/webhooks/openai", content=body, headers=headers)
        assert first.json() == {"status": "ignored"}
        again = await client.post("/webhooks/openai", content=body, headers=headers)
        assert again.json() == {"status": "duplicate"}
        [(kept,)] = app.state.store._conn.execute(
            "SELECT webhook_id FROM inbound_deliveries"
        ).fetchall()
        assert kept.startswith("sha256:") and len(kept) == 7 + 64
        assert len(kept) <= SEEN_ID_MAX_CHARS
