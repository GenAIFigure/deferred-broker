"""Webhook failures that used to escape the dispatcher and restart a delivery at once."""

import asyncio
import contextlib

import httpx
import pytest
from conftest import AUTH, Clock, running
from pydantic import SecretStr, ValidationError
from test_webhooks import SECRET, Capture, hook_settings

from deferred_broker.config import Settings, WebhookEndpoint, endpoint_for
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.webhooks import WebhookQueue

CONTROL_URL = "https://8.8.8.8/hook\u0001x"


def stored_job(store: Store, queue: WebhookQueue, url: str, job_id: str = "job_1") -> Job:
    """A finished job with the registration submit records for ``url``."""
    endpoint = endpoint_for(url, queue._settings.webhook_endpoints)
    job = Job(
        id=job_id,
        provider="fake",
        model="fake-ok",
        tier="soonest",
        state=JobState.COMPLETED,
        created_at=0.0,
        updated_at=0.0,
        deadline=None,
        worst_case_finish=0.0,
        turns_expected=1,
        max_output_tokens=1,
        instructions=None,
        webhook_url=url,
        metadata={},
        decision_reason="test",
        estimate={},
        continuation_id=None,
        last_error=None,
        webhook_endpoint=endpoint.prefix if endpoint is not None else None,
    )
    store.insert_job(job)
    return job


def queue_for(settings: Settings, capture: Capture, clock: Clock) -> tuple[Store, WebhookQueue]:
    store = Store(settings.db_path)
    client = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    return store, WebhookQueue(store, settings, client, clock=clock, rand=lambda: 1.0)


async def test_url_httpx_cannot_build_is_one_counted_attempt(make_settings):
    # Stored before v1.1 tightened check_shape: urlsplit accepts it, httpx does not.
    clock = Clock()
    capture = Capture([200])
    store, queue = queue_for(hook_settings(make_settings), capture, clock)
    queue.enqueue(stored_job(store, queue, CONTROL_URL), JobState.COMPLETED, None)
    assert await queue.run_once() == 1
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "pending" and delivery.attempts == 1
    assert delivery.next_attempt_at == clock() + 10  # 5 * 2**1 at rand 1.0
    assert "control characters" in delivery.last_error
    assert capture.requests == []


async def test_dispatcher_loop_does_not_spin_on_a_failing_delivery(make_settings):
    clock = Clock()
    capture = Capture([200])
    store, queue = queue_for(hook_settings(make_settings), capture, clock)
    queue.enqueue(stored_job(store, queue, CONTROL_URL), JobState.COMPLETED, None)
    calls = 0
    deliver = queue.deliver

    async def counting(delivery):
        nonlocal calls
        calls += 1
        await deliver(delivery)

    queue.deliver = counting  # type: ignore[method-assign]
    loop = asyncio.create_task(queue.run(interval=10))
    try:
        await asyncio.sleep(0.2)
    finally:
        loop.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await loop
    assert calls == 1


async def test_undecodable_secret_is_one_counted_attempt(make_settings):
    # Settings refuses this secret at startup; deliver still copes if one gets through.
    clock = Clock()
    settings = hook_settings(make_settings).model_copy(
        update={
            "webhook_endpoints": (
                WebhookEndpoint("https://hooks.example.com", (SecretStr("whsec_abcde"),)),
            )
        }
    )
    capture = Capture([200])
    store, queue = queue_for(settings, capture, clock)
    queue.enqueue(stored_job(store, queue, "https://hooks.example.com/b"), JobState.COMPLETED, None)
    await queue.run_once()
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "pending" and delivery.attempts == 1
    assert delivery.next_attempt_at > clock()
    assert delivery.last_error == (
        "unexpected binascii.Error while preparing or sending the delivery"
    )
    assert "abcde" not in delivery.last_error
    assert capture.requests == []


async def test_unexpected_error_records_only_its_type(make_settings, monkeypatch):
    clock = Clock()
    capture = Capture([200])
    store, queue = queue_for(hook_settings(make_settings), capture, clock)

    def broken(*args, **kwargs):
        raise RuntimeError("detail that may quote request data")

    monkeypatch.setattr(queue._client, "build_request", broken)
    queue.enqueue(stored_job(store, queue, "https://hooks.example.com/b"), JobState.COMPLETED, None)
    await queue.run_once()
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.attempts == 1 and delivery.next_attempt_at > clock()
    assert delivery.last_error == "unexpected RuntimeError while preparing or sending the delivery"


async def test_error_outside_deliver_still_counts_and_backs_off(make_settings, monkeypatch):
    clock = Clock()
    capture = Capture([200])
    store, queue = queue_for(hook_settings(make_settings), capture, clock)
    queue.enqueue(stored_job(store, queue, "https://hooks.example.com/b"), JobState.COMPLETED, None)

    def broken(job_id):
        raise RuntimeError("store hiccup")

    monkeypatch.setattr(store, "get_job", broken)
    await queue.run_once()
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "pending" and delivery.attempts == 1
    assert delivery.next_attempt_at > clock()
    assert "RuntimeError" in delivery.last_error


def test_backoff_never_overflows(make_settings):
    queue = WebhookQueue(Store(":memory:"), make_settings(), None, rand=lambda: 1.0)  # type: ignore[arg-type]
    assert queue.backoff(1024) == 3600
    assert queue.backoff(10**9) == 3600
    assert queue.backoff(0) == 5


@pytest.mark.parametrize("secret", ["whsec_abcde", "whsec_", "whsec_!!!!"])
def test_bad_whsec_secret_fails_at_startup_without_echoing_it(make_settings, secret):
    with pytest.raises(ValidationError) as caught:
        make_settings(BROKER_WEBHOOK_SECRET=secret)
    message = str(caught.value)
    assert "BROKER_WEBHOOK_SECRET" in message
    assert "input_value" not in message
    key = secret.removeprefix("whsec_")
    assert not key or key not in message


def test_endpoint_keys_must_be_whsec(make_settings):
    # BROKER_WEBHOOK_SECRET took raw secrets too; the endpoint registry takes whsec_ only.
    endpoints = make_settings(BROKER_WEBHOOK_ENDPOINTS=f'{{"https://h.example.com": "{SECRET}"}}')
    assert len(endpoints.webhook_endpoints) == 1
    with pytest.raises(ValidationError):
        make_settings(BROKER_WEBHOOK_ENDPOINTS='{"https://h.example.com": "plain-raw-secret"}')


async def test_submit_rejects_a_url_httpx_cannot_send(make_settings, clock):
    async with running(
        hook_settings(make_settings),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
    ) as (client, app):
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "soonest",
            "webhook_url": CONTROL_URL,
        }
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422
        assert "control characters" in response.text
        assert app.state.store.due_deliveries(clock() + 10**6, 10) == []
