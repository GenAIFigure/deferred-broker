"""One key per webhook receiver, expiry before sending, and timestamp syntax."""

import base64
import json
import logging

import httpx
import pytest
from conftest import AUTH, TOKEN, Clock, running
from pydantic import ValidationError

from deferred_broker.config import Settings, endpoint_for
from deferred_broker.logging import JsonFormatter
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.webhooks import WebhookQueue, sign, verify


def key(label: str) -> str:
    return "whsec_" + base64.b64encode(label.encode().ljust(32, b"-")).decode()


KEY_A, KEY_B, KEY_B_OLD, KEY_T = key("receiver-a"), key("receiver-b"), key("b-old"), key("tenant")
A_URL, B_URL = "https://a.example.com/hooks/in", "https://b.example.com/in"


def endpoints(mapping: dict) -> str:
    return json.dumps(mapping)


def settings(**env: str) -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})


class Capture:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self.status)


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


def queue_for(s: Settings, capture: Capture, clock: Clock) -> tuple[Store, WebhookQueue]:
    store = Store(s.db_path)
    client = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    return store, WebhookQueue(store, s, client, clock=clock, rand=lambda: 1.0)


async def submit_and_finish(client, app, clock, url: str) -> str:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    response = await client.post("/jobs", json={**body, "webhook_url": url}, headers=AUTH)
    assert response.status_code == 202, response.text
    for _ in range(30):
        clock.advance(60)
        await app.state.poller.run_once()
    return response.json()["id"]


# A key per endpoint


async def test_each_receiver_verifies_only_with_its_own_key(make_settings):
    clock = Clock()
    capture = Capture()
    s = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints(
            {"https://a.example.com/hooks": KEY_A, "https://b.example.com": KEY_B}
        )
    )
    async with running(
        s,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(capture)),
    ) as (client, app):
        await submit_and_finish(client, app, clock, A_URL)
        await submit_and_finish(client, app, clock, B_URL)
        assert await app.state.webhooks.run_once() == 2
    by_host = {r.url.host: r for r in capture.requests}
    a, b = by_host["a.example.com"], by_host["b.example.com"]
    now = clock()
    assert verify(KEY_A, dict(a.headers), a.content, now=now)
    assert not verify(KEY_B, dict(a.headers), a.content, now=now)
    assert verify(KEY_B, dict(b.headers), b.content, now=now)
    assert not verify(KEY_A, dict(b.headers), b.content, now=now)


async def test_every_listed_key_signs_for_rotation(make_settings):
    clock = Clock()
    capture = Capture()
    s = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints({"https://b.example.com": [KEY_B, KEY_B_OLD]})
    )
    store, queue = queue_for(s, capture, clock)
    queue.enqueue(stored_job(store, queue, B_URL), JobState.COMPLETED, None)
    await queue.run_once()
    [request] = capture.requests
    header = request.headers["webhook-signature"]
    ts = int(request.headers["webhook-timestamp"])
    msg_id = request.headers["webhook-id"]
    assert header.split() == [
        sign(KEY_B, msg_id, ts, request.content),
        sign(KEY_B_OLD, msg_id, ts, request.content),
    ]
    for each in (KEY_B, KEY_B_OLD):
        assert verify(each, dict(request.headers), request.content, now=clock())


async def test_longest_prefix_wins(make_settings):
    clock = Clock()
    capture = Capture()
    s = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints(
            {"https://a.example.com": KEY_A, "https://a.example.com/tenant": KEY_T}
        )
    )
    store, queue = queue_for(s, capture, clock)
    queue.enqueue(
        stored_job(store, queue, "https://a.example.com/tenant/x", "job_t"),
        JobState.COMPLETED,
        None,
    )
    queue.enqueue(
        stored_job(store, queue, "https://a.example.com/tenantx", "job_a"), JobState.COMPLETED, None
    )
    await queue.run_once()
    by_path = {r.url.path: r for r in capture.requests}
    t, a = by_path["/tenant/x"], by_path["/tenantx"]
    assert t.headers["webhook-signature"].count("v1,") == 1
    assert verify(KEY_T, dict(t.headers), t.content, now=clock())
    assert not verify(KEY_A, dict(t.headers), t.content, now=clock())
    assert verify(KEY_A, dict(a.headers), a.content, now=clock())


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://a.example.com/hooks", "https://a.example.com/hooks"),
        ("https://a.example.com/hooks/", "https://a.example.com/hooks"),
        ("https://a.example.com/hooks/in?x=1", "https://a.example.com/hooks"),
        ("https://A.Example.COM./hooks/in", "https://a.example.com/hooks"),
        ("https://a.example.com:443/hooks/in", "https://a.example.com/hooks"),
        ("https://a.example.com/hooksx", None),
        ("https://a.example.com/Hooks", None),
        ("https://a.example.com:8443/hooks", None),
        ("http://a.example.com/hooks", None),
        ("https://a.example.com.evil.example/hooks", None),
        ("https://a.example.com/hooks/%2e%2e/admin", None),
        ("https://b.example.com/anything", "https://b.example.com/"),
        ("not a url", None),
    ],
)
def test_prefix_matches_at_a_segment_boundary(url, expected):
    s = settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints(
            {"https://a.example.com/hooks": KEY_A, "https://b.example.com/": KEY_B}
        )
    )
    found = endpoint_for(url, s.webhook_endpoints)
    assert (found.prefix if found else None) == expected


async def test_removed_endpoint_fails_the_delivery_without_sending(make_settings):
    clock = Clock()
    capture = Capture()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints({"https://b.example.com": KEY_B}))
    store, queue = queue_for(s, capture, clock)
    # Submitted while a.example.com was registered; the operator removed it since.
    queue.enqueue(stored_job(store, queue, A_URL), JobState.COMPLETED, None)
    await queue.run_once()
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "failed" and delivery.attempts == 0
    assert "BROKER_WEBHOOK_ENDPOINTS" in delivery.last_error and "not sent" in delivery.last_error
    assert capture.requests == []
    assert store.due_deliveries(clock() + 10**7, 10) == []


async def test_submit_refuses_an_unregistered_url_without_a_lookup(make_settings, clock):
    lookups: list[str] = []

    async def resolver(host, port):
        lookups.append(host)
        return ["93.184.216.34"]

    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints({"https://a.example.com/hooks": KEY_A}))
    async with running(s, clock=clock, resolver=resolver) as (client, _):
        base = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        for url in ("https://b.example.com/in", "https://a.example.com/hooksx"):
            response = await client.post("/jobs", json={**base, "webhook_url": url}, headers=AUTH)
            assert response.status_code == 422
            assert "matches no endpoint in BROKER_WEBHOOK_ENDPOINTS" in response.text
        dotted = {**base, "webhook_url": "https://a.example.com/hooks/%2E%2e/admin"}
        response = await client.post("/jobs", json=dotted, headers=AUTH)
        assert response.status_code == 422 and "dot segments" in response.text
        assert lookups == []
        ok = await client.post("/jobs", json={**base, "webhook_url": A_URL}, headers=AUTH)
        assert ok.status_code == 202 and lookups == ["a.example.com"]
        assert (await client.get("/jobs", headers=AUTH)).json()["jobs"][0]["id"] == ok.json()["id"]


# Configuration


def test_old_shared_secret_is_refused_with_a_migration_message():
    for env in (
        {"BROKER_WEBHOOK_SECRET": KEY_A},
        {"BROKER_WEBHOOK_SECRET": KEY_A, "BROKER_WEBHOOK_ENDPOINTS": endpoints({A_URL: KEY_B})},
    ):
        with pytest.raises(ValidationError) as caught:
            settings(**env)
        text = str(caught.value)
        assert "BROKER_WEBHOOK_SECRET is no longer used" in text
        assert "BROKER_WEBHOOK_ENDPOINTS" in text
        assert KEY_A not in text and KEY_A[6:] not in text
    assert settings(BROKER_WEBHOOK_SECRET="  ").webhook_endpoints == ()


def test_endpoints_unset_or_empty_mean_no_webhooks():
    assert settings().webhook_endpoints == ()
    assert settings(BROKER_WEBHOOK_ENDPOINTS="").webhook_endpoints == ()
    assert settings(BROKER_WEBHOOK_ENDPOINTS="{}").webhook_endpoints == ()


@pytest.mark.parametrize(
    ("value", "env", "message"),
    [
        ("[1]", {}, "JSON object"),
        ("not json", {}, "JSON object mapping"),
        (f'{{"{A_URL}": "{KEY_A}", "{A_URL}": "{KEY_B}"}}', {}, "twice"),
        (endpoints({A_URL: KEY_A, B_URL: KEY_A}), {}, "every endpoint needs its own keys"),
        (endpoints({A_URL: [KEY_A, KEY_A]}), {}, "every endpoint needs its own keys"),
        (
            endpoints({"https://a.example.com/x": KEY_A, "https://A.example.com/x/": KEY_B}),
            {},
            "are the same endpoint",
        ),
        (endpoints({"http://a.example.com": KEY_A}), {}, "https"),
        (endpoints({"https://a.example.com/x?y=1": KEY_A}), {}, "query or fragment"),
        (endpoints({"https://a.example.com/x#y": KEY_A}), {}, "query or fragment"),
        (endpoints({"https://u:p@a.example.com/": KEY_A}), {}, "credentials"),
        (endpoints({"https://10.0.0.1/": KEY_A}), {}, "private"),
        (endpoints({"https://a.example.com/%2e%2e/x": KEY_A}), {}, "dot segments"),
        (endpoints({"/relative/path": KEY_A}), {}, "refused"),
        (
            endpoints({"https://a.example.com:8443/": KEY_A}),
            {"BROKER_WEBHOOK_ALLOWED_PORTS": "443"},
            "BROKER_WEBHOOK_ALLOWED_PORTS",
        ),
        (endpoints({A_URL: "plain-raw-secret-0123456789"}), {}, "must start with whsec_"),
        (endpoints({A_URL: "whsec_!!notbase64!!"}), {}, "not valid base64"),
        (endpoints({A_URL: "whsec_" + base64.b64encode(b"short").decode()}), {}, "24 to 64"),
        (endpoints({A_URL: "whsec_" + base64.b64encode(b"x" * 65).decode()}), {}, "24 to 64"),
        (endpoints({A_URL: []}), {}, "1 to 4"),
        (endpoints({A_URL: [key(f"k{i}") for i in range(5)]}), {}, "1 to 4"),
        (endpoints({A_URL: 7}), {}, "key string"),
        (
            endpoints({f"https://h{i}.example.com": key(f"h{i}") for i in range(65)}),
            {},
            "more than 64",
        ),
    ],
)
def test_bad_registry_is_refused_without_echoing_keys(value, env, message):
    with pytest.raises(ValidationError) as caught:
        settings(BROKER_WEBHOOK_ENDPOINTS=value, **env)
    text = str(caught.value)
    assert "BROKER_WEBHOOK_ENDPOINTS" in text and message in text, text
    for secret in (KEY_A, KEY_B, KEY_A[6:], KEY_B[6:], "plain-raw-secret", "notbase64"):
        assert secret not in text
    assert "input_value" not in text


def test_http_prefix_needs_allow_http():
    s = settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints({"http://a.example.com": KEY_A}),
        BROKER_WEBHOOK_ALLOW_HTTP="true",
    )
    assert endpoint_for("http://a.example.com/in", s.webhook_endpoints) is not None


async def test_keys_stay_out_of_repr_health_and_startup_log(make_settings, clock, caplog):
    caplog.set_level(logging.DEBUG)
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=endpoints({A_URL: [KEY_A, KEY_B_OLD], B_URL: KEY_B}))
    assert set(s.secret_values()) >= {KEY_A, KEY_B_OLD, KEY_B}
    async with running(s, clock=clock) as (client, _):
        health = await client.get("/health")
    formatter = JsonFormatter()
    logged = [formatter.format(record) for record in caplog.records]
    assert any("broker started" in line for line in logged)
    texts = [repr(s), str(s), health.text, caplog.text, *logged]
    for text in texts:
        for secret in (KEY_A, KEY_B, KEY_B_OLD):
            assert secret not in text and secret[6:] not in text


# The maximum age is checked before anything is signed or sent


async def test_expired_delivery_is_never_sent(make_settings):
    clock = Clock()
    capture = Capture()
    s = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints({"https://b.example.com": KEY_B}),
        BROKER_WEBHOOK_MAX_AGE_SECONDS="3600",
    )
    store, queue = queue_for(s, capture, clock)
    queue.enqueue(stored_job(store, queue, B_URL), JobState.COMPLETED, None)
    clock.advance(3600)  # the broker was down longer than the maximum age
    await queue.run_once()
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "failed" and delivery.attempts == 0
    assert "BROKER_WEBHOOK_MAX_AGE_SECONDS" in delivery.last_error
    assert capture.requests == []


async def test_expired_retry_is_not_sent_again(make_settings):
    clock = Clock()
    capture = Capture(status=503)
    s = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=endpoints({"https://b.example.com": KEY_B}),
        BROKER_WEBHOOK_MAX_AGE_SECONDS="3600",
    )
    store, queue = queue_for(s, capture, clock)
    queue.enqueue(stored_job(store, queue, B_URL), JobState.COMPLETED, None)
    await queue.run_once()
    assert len(capture.requests) == 1
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "pending" and delivery.last_status == 503
    clock.advance(4000)
    await queue.run_once()
    [delivery] = store.deliveries_for_job("job_1")
    assert delivery.state == "failed" and delivery.attempts == 1
    assert delivery.last_status == 503  # from the one real attempt
    assert len(capture.requests) == 1


# The timestamp is checked for syntax before any arithmetic


@pytest.mark.parametrize(
    "stamp",
    [
        "9" * 400,
        "9" * 13,
        "+1800000000",
        " 1800000000",
        "1_800_000_000",
        "\u0661\u0668\u0660\u0660\u0660\u0660\u0660\u0660\u0660\u0660",
        "-5",
        "",
    ],
)
def test_malformed_timestamps_fail_without_raising(stamp):
    body = b"{}"
    headers = {
        "webhook-id": "msg_1",
        "webhook-timestamp": stamp,
        "webhook-signature": sign(KEY_A, "msg_1", 1_800_000_000, body),
    }
    assert verify(KEY_A, headers, body, now=1_800_000_000) is False


def test_valid_timestamp_still_verifies():
    body = b"{}"
    headers = {
        "webhook-id": "msg_1",
        "webhook-timestamp": "1800000000",
        "webhook-signature": sign(KEY_A, "msg_1", 1_800_000_000, body),
    }
    assert verify(KEY_A, headers, body, now=1_800_000_000)


async def test_inbound_overflow_timestamp_gets_the_ordinary_400(make_settings, clock):
    s = make_settings(OPENAI_WEBHOOK_SECRET=KEY_A)
    async with running(s, clock=clock) as (client, _):
        headers = {
            "webhook-id": "wh_1",
            "webhook-timestamp": "9" * 400,
            "webhook-signature": "v1,AAAA",
        }
        response = await client.post("/webhooks/openai", content=b"{}", headers=headers)
    assert response.status_code == 400
    assert response.json() == {"detail": "invalid webhook signature"}
