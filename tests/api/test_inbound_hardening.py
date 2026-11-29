"""Inbound OpenAI events: a verified webhook-id is handled once, and the receiver
answers without waiting for the job's lock."""

from __future__ import annotations

import asyncio
import base64
import json
import time

import pytest
from conftest import AUTH, running

from deferred_broker.inbound import SEEN_ID_SECONDS
from deferred_broker.providers.base import TurnHandle, TurnStatus
from deferred_broker.states import JobState
from deferred_broker.store import Store
from deferred_broker.webhooks import sign

SECRET = "whsec_" + base64.b64encode(b"inbound-secret-bytes-0123456789").decode()


class Vendor:
    """OpenAI-shaped stub that counts fetches; every fetch reports in_progress."""

    name = "openai"
    tiers = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self) -> None:
        self.fetches = 0

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        return TurnHandle("resp_1", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id):
        self.fetches += 1
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


def delivery(ts: float, msg_id: str = "wh_1") -> tuple[bytes, dict[str, str]]:
    body = json.dumps({"type": "response.completed", "data": {"id": "resp_1"}}).encode()
    stamp = int(ts)
    return body, {
        "webhook-id": msg_id,
        "webhook-timestamp": str(stamp),
        "webhook-signature": sign(SECRET, msg_id, stamp, body),
        "content-type": "application/json",
    }


async def submit(client) -> str:
    body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "8h"}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


def inbound_settings(make_settings):
    return make_settings(OPENAI_WEBHOOK_SECRET=SECRET, BROKER_FAKE_ENABLED="false")


async def test_a_replayed_delivery_is_not_scheduled_twice(make_settings, clock):
    vendor = Vendor()
    settings = inbound_settings(make_settings)
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        job_id = await submit(client)
        body, headers = delivery(clock())
        first = await client.post("/webhooks/openai", content=body, headers=headers)
        assert first.json() == {"status": "scheduled"}
        assert await app.state.poller.run_once() == 1
        after_poll = store.latest_turn(job_id).next_poll_at
        assert after_poll > clock()

        clock.advance(30)  # a vendor retry or a replay, still inside the signature window
        replay = await client.post("/webhooks/openai", content=body, headers=headers)
        assert replay.status_code == 200 and replay.json() == {"status": "duplicate"}
        assert store.latest_turn(job_id).next_poll_at == after_poll
        assert await app.state.poller.run_once() == 0
        assert vendor.fetches == 1

        # Another delivery (its own webhook-id) is scheduled as before.
        other_body, other_headers = delivery(clock(), msg_id="wh_2")
        other = await client.post("/webhooks/openai", content=other_body, headers=other_headers)
        assert other.json() == {"status": "scheduled"}
        assert await app.state.poller.run_once() == 1


async def test_seen_ids_survive_a_restart(make_settings, clock):
    settings = inbound_settings(make_settings)
    async with running(settings, providers={"openai": Vendor()}, clock=clock) as (client, _):
        await submit(client)
        body, headers = delivery(clock())
        assert (await client.post("/webhooks/openai", content=body, headers=headers)).json() == {
            "status": "scheduled"
        }
    async with running(settings, providers={"openai": Vendor()}, clock=clock) as (client, _):
        replay = await client.post("/webhooks/openai", content=body, headers=headers)
        assert replay.json() == {"status": "duplicate"}


async def test_a_delivery_for_a_locked_job_is_answered_at_once(make_settings, clock):
    vendor = Vendor()
    settings = inbound_settings(make_settings)
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        poller = app.state.poller
        job_id = await submit(client)
        turn = store.latest_turn(job_id)
        body, headers = delivery(clock())
        async with poller.locks.hold(job_id):  # a cancel or a follow-up create in flight
            started = time.monotonic()
            response = await asyncio.wait_for(
                client.post("/webhooks/openai", content=body, headers=headers), timeout=0.5
            )
            assert time.monotonic() - started < 0.5
            assert response.json() == {"status": "scheduled"}
            assert store.get_turn(turn.id).next_poll_at == clock()
            # The lock holder reschedules the turn, as a cancel does when it ends.
            store.update_turn(turn.id, next_poll_at=clock() + 3600)
        # Once the lock is free, the coalesced request is asked again: one fetch now.
        assert await poller.run_once() == 1
        assert vendor.fetches == 1


async def test_a_failed_poll_request_does_not_keep_the_id(make_settings, clock, monkeypatch):
    settings = inbound_settings(make_settings)
    async with running(settings, providers={"openai": Vendor()}, clock=clock) as (client, app):
        await submit(client)
        body, headers = delivery(clock())

        def broken(turn):
            raise RuntimeError("database gone")

        monkeypatch.setattr(app.state.poller, "request_poll", broken)
        with pytest.raises(RuntimeError):
            await client.post("/webhooks/openai", content=body, headers=headers)
        monkeypatch.undo()
        # Rolled back with the poll request: the vendor's retry is handled, not dropped.
        retry = await client.post("/webhooks/openai", content=body, headers=headers)
        assert retry.json() == {"status": "scheduled"}


def test_seen_ids_expire_after_the_signature_window(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    assert SEEN_ID_SECONDS > 2 * 300
    assert store.record_inbound_delivery("openai", "wh_1", 100.0 + SEEN_ID_SECONDS, 100.0)
    assert not store.record_inbound_delivery("openai", "wh_1", 200.0 + SEEN_ID_SECONDS, 200.0)
    # Another source keeps its own ids.
    assert store.record_inbound_delivery("google", "wh_1", 200.0 + SEEN_ID_SECONDS, 200.0)
    later = 101.0 + SEEN_ID_SECONDS
    assert store.record_inbound_delivery("openai", "wh_2", later + SEEN_ID_SECONDS, later)
    # wh_1 of openai expired and was pruned by the later insert; the table stays small.
    rows = store._conn.execute("SELECT source, webhook_id FROM inbound_deliveries").fetchall()
    assert sorted(tuple(r) for r in rows) == [("google", "wh_1"), ("openai", "wh_2")]
    store.close()
