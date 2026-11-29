"""A job keeps the webhook registration it was submitted under: signing never moves to
another registration, the registration's current keys sign (rotation), and a removed
registration, or one that no longer owns the URL, fails the delivery without sending it."""

from __future__ import annotations

import base64
import json

import httpx
from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.store import Store
from deferred_broker.webhooks import WebhookQueue, verify


def key(label: str) -> str:
    return "whsec_" + base64.b64encode(label.encode().ljust(32, b"-")).decode()


PARENT_KEY, CHILD_KEY, CHILD_NEW, OTHER_KEY = key("parent"), key("child"), key("new"), key("o")
PARENT = "https://hooks.example.com"
CHILD = "https://hooks.example.com/tenant"
CHILD_URL = "https://hooks.example.com/tenant/in"


class Capture:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self.status)


def registry(mapping: dict[str, object]) -> str:
    return json.dumps(mapping)


async def queue_one_delivery(make_settings, clock: Clock, endpoints: str, url: str) -> str:
    """Submit a job with ``url`` and finish it; its delivery is left pending."""
    capture = Capture()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(
        s,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(capture)),
    ) as (client, app):
        response = await client.post("/jobs", json={**body, "webhook_url": url}, headers=AUTH)
        assert response.status_code == 202, response.text
        for _ in range(30):
            clock.advance(60)
            await app.state.poller.run_once()
        job_id = response.json()["id"]
        [delivery] = app.state.store.deliveries_for_job(job_id)
        assert delivery.state == "pending"
    assert capture.requests == []
    return job_id


async def send_with(make_settings, clock: Clock, endpoints: str) -> tuple[Capture, Store]:
    """Restart with ``endpoints`` and run the webhook queue once."""
    capture = Capture()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)
    store = Store(s.db_path)
    queue = WebhookQueue(
        store,
        s,
        httpx.AsyncClient(transport=httpx.MockTransport(capture)),
        clock=clock,
        rand=lambda: 1.0,
    )
    clock.advance(1)
    await queue.run_once()
    return capture, store


async def test_removing_the_child_registration_does_not_move_signing_to_the_parent(
    make_settings,
):
    clock = Clock()
    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    job_id = await queue_one_delivery(make_settings, clock, both, CHILD_URL)

    capture, store = await send_with(make_settings, clock, registry({PARENT: PARENT_KEY}))

    assert capture.requests == []  # nothing signed with the parent key, nothing sent
    [delivery] = store.deliveries_for_job(job_id)
    assert delivery.state == "failed" and delivery.attempts == 0
    assert "no longer registered" in delivery.last_error
    assert "BROKER_WEBHOOK_ENDPOINTS" in delivery.last_error and "not sent" in delivery.last_error
    assert store.due_deliveries(clock() + 10**7, 10) == []
    store.close()


async def test_adding_a_child_registration_stops_a_queued_parent_delivery(make_settings):
    clock = Clock()
    job_id = await queue_one_delivery(
        make_settings, clock, registry({PARENT: PARENT_KEY}), CHILD_URL
    )

    # The child now owns the URL's path. It is not the receiver the event was meant
    # for, so neither the parent key nor the child key signs, and nothing is sent.
    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    capture, store = await send_with(make_settings, clock, both)

    assert capture.requests == []
    [delivery] = store.deliveries_for_job(job_id)
    assert delivery.state == "failed" and delivery.attempts == 0
    assert "covered by another endpoint" in delivery.last_error
    assert "BROKER_WEBHOOK_ENDPOINTS" in delivery.last_error and "not sent" in delivery.last_error
    store.close()


async def test_the_registration_signs_with_its_current_keys_after_rotation(make_settings):
    clock = Clock()
    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    job_id = await queue_one_delivery(make_settings, clock, both, CHILD_URL)

    # The operator rotates the child to a new key and keeps the old one for a while;
    # the prefix is spelled differently but names the same registration.
    rotated = registry(
        {PARENT: PARENT_KEY, "https://HOOKS.example.com:443/tenant/": [CHILD_NEW, CHILD_KEY]}
    )
    capture, store = await send_with(make_settings, clock, rotated)

    [request] = capture.requests
    assert request.headers["webhook-signature"].count("v1,") == 2
    assert verify(CHILD_NEW, dict(request.headers), request.content, now=clock())
    assert verify(CHILD_KEY, dict(request.headers), request.content, now=clock())
    assert not verify(PARENT_KEY, dict(request.headers), request.content, now=clock())
    assert store.deliveries_for_job(job_id)[0].state == "delivered"
    store.close()


async def test_the_job_records_and_shows_its_registration(make_settings):
    clock = Clock()
    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    job_id = await queue_one_delivery(make_settings, clock, both, CHILD_URL)
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=both)
    store = Store(s.db_path)
    assert store.get_job(job_id).webhook_endpoint == CHILD
    store.close()
    async with running(s, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock) as (
        client,
        _,
    ):
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
    assert view["webhook"]["url"] == CHILD_URL
    assert view["webhook"]["endpoint"] == CHILD


async def test_another_registration_never_signs_for_a_bound_job(make_settings):
    clock = Clock()
    job_id = await queue_one_delivery(
        make_settings, clock, registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY}), CHILD_URL
    )
    # The child prefix now names another host; the parent and an unrelated one remain.
    moved = registry({PARENT: PARENT_KEY, "https://other.example.com/tenant": OTHER_KEY})
    capture, store = await send_with(make_settings, clock, moved)
    assert capture.requests == []
    assert store.deliveries_for_job(job_id)[0].state == "failed"
    store.close()
