"""Webhook paths are compared the way a receiver routes them. A receiver decodes a
percent-encoded path once, so ``/tenant/%61pp`` and ``/tenant/app`` reach the same
route; the broker must never judge such a URL as owned by another registration than
the one that receives it, or a parent-signed event reaches a child receiver.

A percent-encoding of a character that may also appear literally in a path segment
(RFC 3986 unreserved characters, sub-delims, ":" and "@") has two spellings, so it is
refused: in a registration prefix at startup, in a webhook_url at submit, and in a
stored webhook_url before anything is signed. Any other percent-encoding has one
spelling up to the case of its hex digits, which is compared case-insensitively
(RFC 3986 section 6.2.2.1), for registration uniqueness, submit and delivery."""

from __future__ import annotations

import base64
import json

import httpx
import pytest
from conftest import AUTH, Clock, running
from pydantic import ValidationError

from deferred_broker.config import Settings
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.webhooks import WebhookQueue, verify

TOKEN = "x" * 32


def key(label: str) -> str:
    return "whsec_" + base64.b64encode(label.encode().ljust(32, b"-")).decode()


PARENT_KEY, CHILD_KEY = key("parent"), key("child")
PARENT = "https://hooks.example.com"
# Two-spelling escapes: unreserved (a, ~, -, ., _ and a digit), sub-delims, ":" and "@".
AMBIGUOUS = ["%61pp", "%41pp", "app%7e", "app%7E", "a%2Dp", "a%2ep", "a%5Fp", "a%31", "a%2Ab"]
AMBIGUOUS += ["a%21", "a%24", "a%26", "a%27", "a%28", "a%29", "a%2B", "a%2C", "a%3B", "a%3D"]
AMBIGUOUS += ["a%3A", "a%40"]
BODY = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}


class Capture:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(200)


def registry(mapping: dict[str, str]) -> str:
    return json.dumps(mapping)


def settings_with(endpoints: str, **env: str) -> Settings:
    return Settings.from_env(
        {"BROKER_API_TOKEN": TOKEN, "BROKER_WEBHOOK_ENDPOINTS": endpoints, **env}
    )


@pytest.mark.parametrize("segment", AMBIGUOUS)
def test_a_registration_prefix_with_a_two_spelling_escape_is_refused(segment):
    endpoints = registry({PARENT: PARENT_KEY, f"{PARENT}/tenant/{segment}": CHILD_KEY})
    with pytest.raises(ValidationError) as caught:
        settings_with(endpoints)
    assert "percent-encode" in str(caught.value)
    assert CHILD_KEY not in str(caught.value)


def test_prefixes_that_differ_only_in_escape_case_are_one_endpoint():
    endpoints = registry({f"{PARENT}/t/%c3%a9": PARENT_KEY, f"{PARENT}/t/%C3%A9": CHILD_KEY})
    with pytest.raises(ValidationError) as caught:
        settings_with(endpoints)
    assert "same endpoint" in str(caught.value)


@pytest.mark.parametrize("segment", AMBIGUOUS)
async def test_a_webhook_url_with_a_two_spelling_escape_is_refused_at_submit(
    make_settings, segment
):
    clock = Clock()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=registry({PARENT: PARENT_KEY}))
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(s, providers=providers, clock=clock) as (client, app):
        url = f"{PARENT}/tenant/{segment}/in"
        response = await client.post("/jobs", json={**BODY, "webhook_url": url}, headers=AUTH)
        assert response.status_code == 422, response.text
        assert "percent-encode" in response.text
        count = app.state.store._conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        assert count == 0


async def queue_one_delivery(make_settings, clock: Clock, endpoints: str, url: str) -> str:
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)
    async with running(
        s,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(Capture())),
    ) as (client, app):
        response = await client.post("/jobs", json={**BODY, "webhook_url": url}, headers=AUTH)
        assert response.status_code == 202, response.text
        for _ in range(30):
            clock.advance(60)
            await app.state.poller.run_once()
        job_id = str(response.json()["id"])
        [delivery] = app.state.store.deliveries_for_job(job_id)
        assert delivery.state == "pending"
    return job_id


async def send_with(make_settings, clock: Clock, endpoints: str) -> tuple[Capture, Store]:
    capture = Capture()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)
    store = Store(s.db_path)
    queue = WebhookQueue(
        store, s, httpx.AsyncClient(transport=httpx.MockTransport(capture)), clock=clock
    )
    clock.advance(1)
    await queue.run_once()
    return capture, store


async def test_a_child_spelled_with_other_escape_case_takes_the_path_from_the_parent(
    make_settings,
):
    clock = Clock()
    url = f"{PARENT}/tenant/%C3%A9/in"
    job_id = await queue_one_delivery(make_settings, clock, registry({PARENT: PARENT_KEY}), url)

    # The receiver decodes both spellings to /tenant/é: the child now owns the path.
    delegated = registry({PARENT: PARENT_KEY, f"{PARENT}/tenant/%c3%a9": CHILD_KEY})
    capture, store = await send_with(make_settings, clock, delegated)

    assert capture.requests == []
    [delivery] = store.deliveries_for_job(job_id)
    assert delivery.state == "failed" and delivery.attempts == 0
    assert "covered by another endpoint" in (delivery.last_error or "")
    store.close()


async def test_a_job_url_in_other_escape_case_is_signed_by_the_registration_it_reaches(
    make_settings,
):
    clock = Clock()
    child = f"{PARENT}/tenant/%c3%a9"
    both = registry({PARENT: PARENT_KEY, child: CHILD_KEY})
    job_id = await queue_one_delivery(make_settings, clock, both, f"{PARENT}/tenant/%C3%A9/in")

    capture, store = await send_with(make_settings, clock, both)

    [request] = capture.requests
    assert verify(CHILD_KEY, dict(request.headers), request.content, now=clock())
    assert not verify(PARENT_KEY, dict(request.headers), request.content, now=clock())
    assert store.get_job(job_id).webhook_endpoint == child
    store.close()


async def test_a_stored_url_with_a_two_spelling_escape_is_never_signed(make_settings):
    clock = Clock()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=registry({PARENT: PARENT_KEY}))
    store = Store(s.db_path)
    store.insert_job(
        Job(
            "job_escaped",
            "fake",
            "fake-ok",
            "soonest",
            JobState.COMPLETED,
            clock(),
            clock(),
            None,
            clock(),
            1,
            256,
            None,
            f"{PARENT}/tenant/%61pp/in",
            {},
            "r",
            {},
            None,
            None,
            webhook_endpoint=PARENT,
        )
    )
    capture = Capture()
    queue = WebhookQueue(
        store, s, httpx.AsyncClient(transport=httpx.MockTransport(capture)), clock=clock
    )
    queue.enqueue(store.get_job("job_escaped"), JobState.COMPLETED, None)
    await queue.run_once()

    assert capture.requests == []
    [delivery] = store.deliveries_for_job("job_escaped")
    assert delivery.state in ("failed", "pending") and delivery.delivered_at is None
    assert "percent-encode" in (delivery.last_error or "")
    store.close()
