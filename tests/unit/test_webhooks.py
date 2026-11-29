import asyncio
import base64
import contextlib
import hashlib
import hmac
import json

import httpcore
import httpx
import pytest
from conftest import AUTH, Clock, running
from test_ssrf import OK, RecordingBackend, resolver_for

from deferred_broker.config import endpoint_for
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.ssrf import vetted_client
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.webhooks import WebhookQueue, secret_bytes, sign, verify

SECRET = "whsec_" + base64.b64encode(b"0123456789abcdef0123456789abcdef").decode()
SLOW_KEY = "whsec_" + base64.b64encode(b"slow-receiver-key-0123456789abcd").decode()
FAST_KEY = "whsec_" + base64.b64encode(b"fast-receiver-key-0123456789abcd").decode()
# One key per receiver (BROKER_WEBHOOK_ENDPOINTS replaced the shared BROKER_WEBHOOK_SECRET).
ENDPOINTS = json.dumps(
    {
        "https://hooks.example.com": SECRET,
        "https://slow.example.com": SLOW_KEY,
        "https://fast.example.com": FAST_KEY,
    }
)
BODY = b'{"type":"job.completed","job_id":"job_1"}'
NOW = 1_800_000_000


def headers_for(body: bytes = BODY, ts: int = NOW, msg_id: str = "msg_1") -> dict[str, str]:
    return {
        "webhook-id": msg_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": sign(SECRET, msg_id, ts, body),
    }


def test_signature_matches_independent_computation():
    key = base64.b64decode(SECRET.removeprefix("whsec_"))
    mac = hmac.new(key, b"msg_1.1800000000." + BODY, hashlib.sha256).digest()
    assert sign(SECRET, "msg_1", NOW, BODY) == "v1," + base64.b64encode(mac).decode()


def test_raw_secret_is_used_as_bytes():
    assert secret_bytes("plain-secret") == b"plain-secret"
    assert secret_bytes(SECRET) == b"0123456789abcdef0123456789abcdef"


def test_round_trip():
    assert verify(SECRET, headers_for(), BODY, now=NOW)


def test_tampered_body_id_or_timestamp_fails():
    h = headers_for()
    assert not verify(SECRET, h, BODY + b" ", now=NOW)
    assert not verify(SECRET, {**h, "webhook-id": "msg_2"}, BODY, now=NOW)
    assert not verify(SECRET, {**h, "webhook-timestamp": str(NOW + 1)}, BODY, now=NOW)
    assert not verify("whsec_" + base64.b64encode(b"other").decode(), h, BODY, now=NOW)


def test_timestamp_tolerance_both_ways():
    assert verify(SECRET, headers_for(ts=NOW - 300), BODY, now=NOW)
    assert verify(SECRET, headers_for(ts=NOW + 300), BODY, now=NOW)
    assert not verify(SECRET, headers_for(ts=NOW - 301), BODY, now=NOW)
    assert not verify(SECRET, headers_for(ts=NOW + 301), BODY, now=NOW)


def test_several_signatures_one_valid():
    h = headers_for()
    h["webhook-signature"] = "v1,AAAA " + h["webhook-signature"] + " v2,BBBB"
    assert verify(SECRET, h, BODY, now=NOW)


@pytest.mark.parametrize("missing", ["webhook-id", "webhook-timestamp", "webhook-signature"])
def test_missing_headers_fail(missing):
    h = headers_for()
    del h[missing]
    assert not verify(SECRET, h, BODY, now=NOW)


def test_bad_timestamp_and_bad_secret_fail():
    assert not verify(SECRET, {**headers_for(), "webhook-timestamp": "soon"}, BODY, now=NOW)
    assert not verify("whsec_!!notbase64", headers_for(), BODY, now=NOW)


class Capture:
    def __init__(self, statuses: list[int]) -> None:
        self.statuses = statuses
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        status = self.statuses[min(len(self.requests), len(self.statuses)) - 1]
        return httpx.Response(status)


def hook_settings(make_settings, **env):
    return make_settings(BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS, **env)


async def finished_job(client, app, clock, model="fake-ok"):
    body = {
        "provider": "fake",
        "model": model,
        "input": "hello",
        "tier": "soonest",
        "webhook_url": "https://hooks.example.com/broker",
    }
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    for _ in range(30):
        clock.advance(60)
        await app.state.poller.run_once()
    return response.json()["id"]


async def test_delivery_is_signed_and_has_no_output_by_default(make_settings):
    clock = Clock()
    capture = Capture([200])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    async with running(
        hook_settings(make_settings),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        job_id = await finished_job(client, app, clock)
        assert await app.state.webhooks.run_once() == 1
        request = capture.requests[0]
        assert verify(SECRET, dict(request.headers), request.content, now=clock())
        payload = json.loads(request.content)
        assert payload["type"] == "job.completed"
        assert payload["job_id"] == job_id
        assert "output_text" not in payload
        assert "http" not in json.dumps(payload["summary"])
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["webhook"]["deliveries"][0]["state"] == "delivered"


async def test_output_included_when_enabled(make_settings):
    clock = Clock()
    capture = Capture([200])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    async with running(
        hook_settings(make_settings, BROKER_WEBHOOK_INCLUDE_OUTPUT="true"),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        await finished_job(client, app, clock)
        await app.state.webhooks.run_once()
        assert json.loads(capture.requests[0].content)["output_text"] == "fake output"


async def test_requires_action_fires_an_event(make_settings):
    clock = Clock()
    capture = Capture([200])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    async with running(
        hook_settings(make_settings),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        await finished_job(client, app, clock, model="fake-tool")
        await app.state.webhooks.run_once()
        assert json.loads(capture.requests[0].content)["type"] == "job.requires_action"


async def test_retries_with_full_jitter_then_gives_up(make_settings):
    clock = Clock()
    capture = Capture([500])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    settings = hook_settings(make_settings, BROKER_WEBHOOK_MAX_ATTEMPTS="3")
    async with running(
        settings,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        job_id = await finished_job(client, app, clock)
        store: Store = app.state.store
        for attempt in (1, 2, 3):
            await app.state.webhooks.run_once()
            d = store.deliveries_for_job(job_id)[0]
            assert d.attempts == attempt
            assert d.last_status == 500
            assert d.state == ("failed" if attempt == 3 else "pending")
            assert clock() <= d.next_attempt_at <= clock() + 5 * 2**attempt
            clock.advance(5 * 2**attempt + 1)
        assert len(capture.requests) == 3


async def test_max_age_stops_retries(make_settings):
    clock = Clock()
    capture = Capture([503])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    settings = hook_settings(make_settings, BROKER_WEBHOOK_MAX_AGE_SECONDS="10")
    async with running(
        settings,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        job_id = await finished_job(client, app, clock)
        clock.advance(11)
        await app.state.webhooks.run_once()
        assert app.state.store.deliveries_for_job(job_id)[0].state == "failed"


def test_backoff_is_full_jitter(make_settings, tmp_path):
    settings = make_settings()
    q_low = WebhookQueue(Store(":memory:"), settings, None, rand=lambda: 0.0)  # type: ignore[arg-type]
    q_high = WebhookQueue(Store(":memory:"), settings, None, rand=lambda: 1.0)  # type: ignore[arg-type]
    assert q_low.backoff(3) == 0
    assert q_high.backoff(3) == 40
    assert q_high.backoff(30) == 3600


async def test_delivery_rechecks_and_blocks_rebinding(make_settings):
    clock = Clock()
    # Submit sees a public address; the delivery connect sees loopback.
    resolve = resolver_for(["93.184.216.34"], ["127.0.0.1"])
    inner = RecordingBackend(OK)
    settings = hook_settings(make_settings)
    hook = vetted_client(settings, resolve, inner)
    async with running(
        settings,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
        resolver=resolve,
    ) as (client, app):
        job_id = await finished_job(client, app, clock)
        await app.state.webhooks.run_once()
        d = app.state.store.deliveries_for_job(job_id)[0]
        assert d.state == "pending" and "loopback" in d.last_error
        assert inner.log == []


async def test_delivery_through_vetted_client_succeeds(make_settings):
    clock = Clock()
    inner = RecordingBackend(OK)
    settings = hook_settings(make_settings)
    hook = vetted_client(settings, resolver_for(["93.184.216.34"]), inner)
    async with running(
        settings,
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        job_id = await finished_job(client, app, clock)
        await app.state.webhooks.run_once()
        assert app.state.store.deliveries_for_job(job_id)[0].state == "delivered"
        assert inner.log == [("tcp", "93.184.216.34:443"), ("tls", "hooks.example.com")]


async def test_redirect_counts_as_failure(make_settings):
    clock = Clock()
    capture = Capture([302])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture), follow_redirects=False)
    async with running(
        hook_settings(make_settings),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        job_id = await finished_job(client, app, clock)
        await app.state.webhooks.run_once()
        d = app.state.store.deliveries_for_job(job_id)[0]
        assert d.state == "pending" and "redirects are not followed" in d.last_error
        assert len(capture.requests) == 1


def test_documented_verification_snippet_accepts_broker_signatures():
    import re
    import time
    from pathlib import Path

    readme = (Path(__file__).parents[2] / "docs" / "api.md").read_text()
    snippet = re.search(r"Verify a delivery:\n\n```python\n(.*?)```", readme, re.S).group(1)
    namespace: dict = {}
    exec(snippet, namespace)  # noqa: S102 (our own documentation)
    now = int(time.time())
    assert namespace["verify"](SECRET, headers_for(ts=now), BODY)
    assert not namespace["verify"](SECRET, headers_for(ts=now), BODY + b"x")
    assert namespace["verify"](
        "raw-secret",
        {
            "webhook-id": "m",
            "webhook-timestamp": str(now),
            "webhook-signature": sign("raw-secret", "m", now, BODY),
        },
        BODY,
    )


class HangingStream(httpcore.AsyncNetworkStream):
    """A receiver that accepts the request and never answers."""

    async def read(self, max_bytes, timeout=None):
        await asyncio.sleep(3600)
        return b""

    async def write(self, buffer, timeout=None):
        return None

    async def aclose(self):
        return None

    async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        return self

    def get_extra_info(self, info):
        return None


SLOW_IP, FAST_IP = "93.184.216.34", "93.184.216.35"


class SlowAndFast(httpcore.AsyncNetworkBackend):
    def __init__(self) -> None:
        self.fast = RecordingBackend(OK)

    async def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        if host == SLOW_IP:
            return HangingStream()
        return await self.fast.connect_tcp(host, port, timeout, local_address, socket_options)

    async def sleep(self, seconds: float) -> None:
        return None


async def by_name(host, port):
    return {"slow.example.com": [SLOW_IP], "fast.example.com": [FAST_IP]}[host]


def queue_with(make_settings, timeout: str) -> tuple[Store, WebhookQueue]:
    settings = hook_settings(make_settings, BROKER_WEBHOOK_TIMEOUT_SECONDS=timeout)
    store = Store(settings.db_path)
    return store, WebhookQueue(store, settings, vetted_client(settings, by_name, SlowAndFast()))


def stored_job(store: Store, queue: WebhookQueue, job_id: str, host: str) -> Job:
    """A finished job with the registration submit records for its URL."""
    endpoint = endpoint_for(f"https://{host}/hook", queue._settings.webhook_endpoints)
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
        webhook_url=f"https://{host}/hook",
        metadata={},
        decision_reason="test",
        estimate={},
        continuation_id=None,
        last_error=None,
        webhook_endpoint=endpoint.prefix if endpoint is not None else None,
    )
    store.insert_job(job)
    return job


async def test_delivery_has_a_total_time_limit(make_settings):
    store, queue = queue_with(make_settings, timeout="0.2")
    queue.enqueue(
        stored_job(store, queue, "job_slow", "slow.example.com"), JobState.COMPLETED, None
    )
    await asyncio.wait_for(queue.run_once(), timeout=5)
    [delivery] = store.deliveries_for_job("job_slow")
    assert delivery.state == "pending" and delivery.attempts == 1
    assert "BROKER_WEBHOOK_TIMEOUT_SECONDS" in delivery.last_error


async def test_slow_receiver_does_not_hold_up_other_deliveries(make_settings):
    store, queue = queue_with(make_settings, timeout="30")
    loop = asyncio.create_task(queue.run(interval=0.01))
    try:
        queue.enqueue(
            stored_job(store, queue, "job_slow", "slow.example.com"), JobState.COMPLETED, None
        )
        await asyncio.sleep(0.05)  # the slow delivery is now in flight
        queue.enqueue(
            stored_job(store, queue, "job_fast", "fast.example.com"), JobState.COMPLETED, None
        )
        for _ in range(100):
            if store.deliveries_for_job("job_fast")[0].state == "delivered":
                break
            await asyncio.sleep(0.01)
        assert store.deliveries_for_job("job_fast")[0].state == "delivered"
        assert store.deliveries_for_job("job_slow")[0].attempts == 0  # still in flight
    finally:
        loop.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await loop


async def test_payload_carries_metadata_and_deadline_missed(make_settings):
    clock = Clock()
    capture = Capture([200])
    hook = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    async with running(
        hook_settings(make_settings),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        webhook_client=hook,
    ) as (client, app):
        for deadline_hours, missed in ((0.01, True), (24, False)):
            body = {
                "provider": "fake",
                "model": "fake-ok",
                "input": "hello",
                "tier": "soonest",
                "deadline_hours": deadline_hours,  # 36 s: the fake needs 300 s
                "webhook_url": "https://hooks.example.com/broker",
                "metadata": {"ticket": "OPS-12"},
            }
            response = await client.post("/jobs", json=body, headers=AUTH)
            assert response.status_code == 202, response.text
            for _ in range(30):
                clock.advance(60)
                await app.state.poller.run_once()
            await app.state.webhooks.run_once()
            summary = json.loads(capture.requests[-1].content)["summary"]
            assert summary["metadata"] == {"ticket": "OPS-12"}
            assert summary["deadline_missed"] is missed
