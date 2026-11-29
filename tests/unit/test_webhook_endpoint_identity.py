"""A job keeps the webhook registration it was submitted under: signing never moves to
another registration, the registration's current keys sign (rotation), and a removed
registration fails the delivery without sending it."""

from __future__ import annotations

import base64
import json
import sqlite3

import httpx
from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, Store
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


async def test_adding_a_child_registration_does_not_take_over_a_queued_delivery(
    make_settings,
):
    clock = Clock()
    job_id = await queue_one_delivery(
        make_settings, clock, registry({PARENT: PARENT_KEY}), CHILD_URL
    )

    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    capture, store = await send_with(make_settings, clock, both)

    [request] = capture.requests
    assert verify(PARENT_KEY, dict(request.headers), request.content, now=clock())
    assert not verify(CHILD_KEY, dict(request.headers), request.content, now=clock())
    assert store.deliveries_for_job(job_id)[0].state == "delivered"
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


def _legacy_row(path: str, job_id: str, url: str | None) -> None:
    """A job row as 1.3.0 or 1.2 stored it: a webhook_url and no recorded registration."""
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,"
        " deadline, worst_case_finish, turns_expected, max_output_tokens, instructions,"
        " webhook_url, metadata, decision_reason, estimate, continuation_id, last_error,"
        " idempotency_key, tools, vendor_options, tools_redacted) VALUES (?, 'fake',"
        " 'fake-ok', 'soonest', 'completed', 0, 0, NULL, 0, 1, 1, NULL, ?, '{}', 'r', '{}',"
        " NULL, NULL, NULL, NULL, NULL, 0)",
        (job_id, url),
    )
    conn.commit()
    conn.close()


def _schema_before_identity(path: str) -> None:
    """Schema as it stood before the registration column (version 8)."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:8], start=1):
        conn.execute("BEGIN")
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
        conn.execute("COMMIT")
    conn.close()


async def test_a_legacy_job_is_bound_to_its_registration_at_the_first_start(make_settings):
    clock = Clock()
    path = make_settings().db_path
    _schema_before_identity(path)
    _legacy_row(path, "job_legacy", CHILD_URL)
    _legacy_row(path, "job_nowhere", "https://elsewhere.example.com/in")

    # First start with the 1.3.x registry: the legacy job is bound to the child.
    both = registry({PARENT: PARENT_KEY, CHILD: CHILD_KEY})
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=both)
    store = Store(path)
    WebhookQueue(store, s, httpx.AsyncClient(transport=httpx.MockTransport(Capture())))
    assert store.get_job("job_legacy").webhook_endpoint == CHILD
    # A URL that matches no registration stays unbound; it is not sent (below).
    assert store.get_job("job_nowhere").webhook_endpoint is None
    store.close()

    # The child is removed later: the legacy job's delivery fails, like a new job's.
    capture = Capture()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=registry({PARENT: PARENT_KEY}))
    store = Store(path)
    queue = WebhookQueue(
        store, s, httpx.AsyncClient(transport=httpx.MockTransport(capture)), clock=clock
    )
    for job_id in ("job_legacy", "job_nowhere"):
        queue.enqueue(store.get_job(job_id), JobState.COMPLETED, None)
    await queue.run_once()
    assert capture.requests == []
    legacy, nowhere = (store.deliveries_for_job(j)[0] for j in ("job_legacy", "job_nowhere"))
    assert legacy.state == "failed" and "no longer registered" in legacy.last_error
    assert nowhere.state == "failed" and "matches no endpoint" in nowhere.last_error
    assert store.get_job("job_nowhere").webhook_endpoint is None
    store.close()


async def test_binding_leaves_bound_jobs_and_jobs_without_webhooks_alone(make_settings):
    path = make_settings().db_path
    _schema_before_identity(path)
    _legacy_row(path, "job_plain", None)
    store = Store(path)
    store._conn.execute(
        "UPDATE jobs SET webhook_url = ?, webhook_endpoint = ? WHERE id = 'job_plain'",
        (CHILD_URL, PARENT),
    )
    _legacy_row(path, "job_none", None)
    assert store.bind_webhook_endpoints(lambda url: CHILD) == 0
    assert store.get_job("job_plain").webhook_endpoint == PARENT
    assert store.get_job("job_none").webhook_endpoint is None
    store.close()


async def test_without_a_registry_legacy_jobs_stay_unbound(make_settings):
    path = make_settings().db_path
    _schema_before_identity(path)
    _legacy_row(path, "job_legacy", CHILD_URL)
    store = Store(path)
    WebhookQueue(
        store, make_settings(), httpx.AsyncClient(transport=httpx.MockTransport(Capture()))
    )
    assert store.get_job("job_legacy").webhook_endpoint is None
    store.close()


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
