"""A delivery is signed only while the registration the job was submitted under still
owns the webhook_url. When the operator delegates the URL's path to another receiver
(a longer prefix with its own key), that receiver is not the one the event was meant
for: the delivery fails without being signed with either key or sent, with the reason
recorded. Registrations come from configuration, so a delegation takes effect at a
restart, also for a delivery that is waiting for its next retry."""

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


PARENT_KEY, CHILD_KEY, DEEP_KEY, SIBLING_KEY = key("parent"), key("child"), key("deep"), key("sib")
PARENT = "https://hooks.example.com"
CHILD = "https://hooks.example.com/tenant"
DEEP = "https://hooks.example.com/tenant/in"
CHILD_URL = "https://hooks.example.com/tenant/in"
DEEP_URL = "https://hooks.example.com/tenant/in/events"


class Capture:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self.status)


def registry(mapping: dict[str, str]) -> str:
    return json.dumps(mapping)


async def queue_one_delivery(make_settings, clock: Clock, endpoints: str, url: str) -> str:
    """Submit a job with ``url`` under ``endpoints`` and finish it; its delivery is pending."""
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(
        s,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(Capture())),
    ) as (client, app):
        response = await client.post("/jobs", json={**body, "webhook_url": url}, headers=AUTH)
        assert response.status_code == 202, response.text
        for _ in range(30):
            clock.advance(60)
            await app.state.poller.run_once()
        job_id = response.json()["id"]
        [delivery] = app.state.store.deliveries_for_job(job_id)
        assert delivery.state == "pending"
    return str(job_id)


async def send_with(
    make_settings, clock: Clock, endpoints: str, status: int = 200
) -> tuple[Capture, Store]:
    """Start with ``endpoints`` (a restart) and run the webhook queue once."""
    capture = Capture(status)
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


def assert_given_up_unsigned(store: Store, job_id: str, attempts: int) -> None:
    [delivery] = store.deliveries_for_job(job_id)
    assert delivery.state == "failed"
    assert delivery.attempts == attempts  # no attempt was made: nothing signed or sent
    assert delivery.last_error and "not sent" in delivery.last_error
    assert "BROKER_WEBHOOK_ENDPOINTS" in delivery.last_error
    assert store.due_deliveries(10**12, 10) == []


async def test_a_path_delegated_to_a_new_receiver_gets_no_parent_signed_delivery(make_settings):
    clock = Clock()
    job_id = await queue_one_delivery(
        make_settings, clock, registry({PARENT: PARENT_KEY}), CHILD_URL
    )

    # The operator gives /tenant to another receiver with its own key and restarts.
    delegated = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    capture, store = await send_with(make_settings, clock, delegated)

    assert capture.requests == []  # neither the parent nor the child key signed anything
    assert_given_up_unsigned(store, job_id, attempts=0)
    store.close()


async def test_a_delivery_waiting_for_a_retry_is_not_sent_after_its_path_is_delegated(
    make_settings,
):
    clock = Clock()
    parent_only = registry({PARENT: PARENT_KEY})
    job_id = await queue_one_delivery(make_settings, clock, parent_only, CHILD_URL)

    # The first attempt reaches the parent's receiver, which fails it: a retry is due later.
    capture, store = await send_with(make_settings, clock, parent_only, status=503)
    assert len(capture.requests) == 1
    [delivery] = store.deliveries_for_job(job_id)
    assert delivery.state == "pending" and delivery.attempts == 1
    store.close()

    clock.advance(3600)  # past the backoff, well within the maximum age
    delegated = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    capture, store = await send_with(make_settings, clock, delegated)

    assert capture.requests == []
    assert_given_up_unsigned(store, job_id, attempts=1)
    store.close()


async def test_a_bound_child_does_not_sign_for_a_path_delegated_below_it(make_settings):
    clock = Clock()
    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    job_id = await queue_one_delivery(make_settings, clock, both, DEEP_URL)

    deeper = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY, DEEP: DEEP_KEY})
    capture, store = await send_with(make_settings, clock, deeper)

    assert capture.requests == []
    assert_given_up_unsigned(store, job_id, attempts=0)
    store.close()


async def test_a_registration_that_does_not_cover_the_url_changes_nothing(make_settings):
    clock = Clock()
    job_id = await queue_one_delivery(
        make_settings, clock, registry({PARENT: PARENT_KEY}), CHILD_URL
    )

    # /tenant2 and /tenant/other do not cover /tenant/in (segment boundaries), and
    # another host never does: the parent still owns the URL and signs.
    unrelated = registry(
        {
            PARENT: PARENT_KEY,
            "https://hooks.example.com/tenant2": SIBLING_KEY,
            "https://hooks.example.com/tenant/other": CHILD_KEY,
            "https://elsewhere.example.com/tenant": DEEP_KEY,
        }
    )
    capture, store = await send_with(make_settings, clock, unrelated)

    [request] = capture.requests
    assert str(request.url) == CHILD_URL
    assert verify(PARENT_KEY, dict(request.headers), request.content, now=clock())
    for other in (SIBLING_KEY, CHILD_KEY, DEEP_KEY):
        assert not verify(other, dict(request.headers), request.content, now=clock())
    assert store.deliveries_for_job(job_id)[0].state == "delivered"
    store.close()
