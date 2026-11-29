"""GET /health poller progress: counts only, cached, and 503 on a stalled dispatcher."""

import base64
import json

from conftest import AUTH, START, running

from deferred_broker.poller import PROGRESS_TTL_SECONDS, STALL_MIN_SECONDS
from deferred_broker.providers.fake import FakeProvider

SECRET = "whsec_" + base64.b64encode(b"test-receiver-key-0123456789abcd").decode()
ENDPOINTS = json.dumps({"https://hooks.example.com": SECRET})
POLLER_KEYS = {
    "last_scan_age_seconds",
    "in_flight",
    "due",
    "overdue",
    "oldest_overdue_seconds",
    "webhook_queue",
}


async def submit(client, model="fake-ok", tier="soonest", **extra):
    body = {"provider": "fake", "model": model, "input": "hello", "tier": tier, **extra}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


async def test_exact_key_set_without_auth(make_settings, clock):
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=fake, clock=clock) as (client, app):
        response = await client.get("/health")
        assert response.status_code == 200
        body = response.json()
        assert set(body) == {"status", "db", "poller"}
        assert set(body["poller"]) == POLLER_KEYS
        assert body["status"] == "ok" and body["db"] == "ok"
        assert body["poller"] == {
            "last_scan_age_seconds": None,
            "in_flight": 0,
            "due": 0,
            "overdue": 0,
            "oldest_overdue_seconds": None,
            "webhook_queue": 0,
        }
        await app.state.poller.run_once()
        clock.advance(2)
        assert (await client.get("/health")).json()["poller"]["last_scan_age_seconds"] == 2.0
        # A token adds nothing to the public route.
        authed = await client.get("/health", headers=AUTH)
        assert set(authed.json()) == {"status", "db", "poller"}
        assert set(authed.json()["poller"]) == POLLER_KEYS


async def test_body_names_no_job_model_url_tenant_or_error(make_settings, clock):
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS, BROKER_OVERDUE_GRACE_SECONDS="0")
    async with running(settings, providers=fake, clock=clock) as (client, app):
        hook = "https://hooks.example.com/private-hook-path"
        meta = {"tenant": "tenant-acme-7731"}
        jobs = [
            await submit(client, model="fake-ok", webhook_url=hook, metadata=meta),
            await submit(client, model="fake-fail", webhook_url=hook, metadata=meta),
            await submit(client, model="fake-slow", tier="2h", metadata=meta),
        ]
        for _ in range(20):
            clock.advance(30)
            await app.state.poller.run_once()
        clock.advance(3 * 3600)  # the 2h job is overdue now
        store = app.state.store
        store.update_turn(store.latest_turn(jobs[2]).id, next_poll_at=clock())
        response = await client.get("/health")
        text = response.text
        body = response.json()
        # The counts are real, so the body is not empty by accident.
        assert body["poller"]["webhook_queue"] == 2
        assert body["poller"]["due"] == 1
        assert body["poller"]["overdue"] == 1
        vendor_ids = [store.latest_turn(j).vendor_id for j in jobs]
        forbidden = [
            *jobs,
            *vendor_ids,
            "fake",  # provider and model names
            "hooks.example.com",
            "private-hook-path",
            "tenant",
            "acme",
            "scripted failure",
            "hello",
        ]
        for needle in forbidden:
            assert needle not in text, needle


async def test_counts_with_an_injected_clock(make_settings, clock):
    # time_scale 10: a 2h turn with 600 s grace is overdue (7200 + 600) / 10 = 780 s in.
    fake = {"fake": FakeProvider(speed=10, clock=clock)}
    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS, BROKER_OVERDUE_GRACE_SECONDS="600")
    async with running(settings, providers=fake, clock=clock) as (client, app):
        store = app.state.store
        window = await submit(client, model="fake-slow", tier="2h")
        fast = await submit(client, webhook_url="https://hooks.example.com/a")
        window_turn = store.latest_turn(window)
        fast_turn = store.latest_turn(fast)
        assert window_turn.target_hours == 2.0 and fast_turn.target_hours == 0.0
        store.update_turn(window_turn.id, next_poll_at=START + 10_000)
        store.update_turn(fast_turn.id, next_poll_at=START + 1)

        async def poller_body():
            # No dispatcher runs here, so the status turns degraded after 60 s; the
            # counts are what this test checks.
            return (await client.get("/health")).json()["poller"]

        assert await poller_body() == {
            "last_scan_age_seconds": None,
            "in_flight": 0,
            "due": 0,
            "overdue": 0,
            "oldest_overdue_seconds": None,
            "webhook_queue": 0,
        }
        clock.advance(PROGRESS_TTL_SECONDS)  # START + 5: the fast turn is due
        got = await poller_body()
        assert (got["due"], got["overdue"], got["oldest_overdue_seconds"]) == (1, 0, None)
        # The fast turn is best effort (soonest, stored as 0 h): never overdue, also
        # after the 600 / 10 = 60 s grace.
        clock.advance(60)  # START + 65
        got = await poller_body()
        assert (got["due"], got["overdue"], got["oldest_overdue_seconds"]) == (1, 0, None)
        clock.advance(735)  # START + 800: the 2h turn is overdue since START + 780
        got = await poller_body()
        assert (got["due"], got["overdue"], got["oldest_overdue_seconds"]) == (1, 1, 20.0)
        # Finish the fast job: it leaves due and overdue, and its webhook is queued.
        await app.state.poller.run_once()
        assert store.get_job(fast).state.value == "completed"
        clock.advance(PROGRESS_TTL_SECONDS)  # START + 805
        got = await poller_body()
        assert (got["due"], got["overdue"], got["webhook_queue"]) == (0, 1, 1)
        assert got["oldest_overdue_seconds"] == 25.0  # START + 780, the 2h turn
        assert got["last_scan_age_seconds"] == 5.0
        # Delivered: the queue is empty again.
        delivery = store.deliveries_for_job(fast)[0]
        store.update_delivery(
            delivery.id,
            state="delivered",
            attempts=1,
            next_attempt_at=clock(),
            last_status=200,
            last_error=None,
            delivered_at=clock(),
        )
        clock.advance(PROGRESS_TTL_SECONDS)
        assert (await poller_body())["webhook_queue"] == 0


async def test_degraded_when_the_dispatcher_stalls(make_settings, clock):
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=fake, clock=clock) as (client, app):
        assert (await client.get("/health")).status_code == 200
        clock.advance(STALL_MIN_SECONDS - 1)  # no scan yet, but within the threshold
        assert (await client.get("/health")).status_code == 200
        clock.advance(2)
        response = await client.get("/health")
        assert response.status_code == 503
        assert response.json()["status"] == "degraded"
        assert response.json()["db"] == "ok"
        await app.state.poller.run_once()
        assert (await client.get("/health")).status_code == 200
        clock.advance(STALL_MIN_SECONDS + 1)
        assert (await client.get("/health")).status_code == 503


async def test_stall_threshold_follows_a_long_scan_interval(make_settings, clock):
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    settings = make_settings(BROKER_POLL_SCAN_SECONDS="10")  # threshold 10 x 10 = 100 s
    async with running(settings, providers=fake, clock=clock) as (client, app):
        await app.state.poller.run_once()
        clock.advance(99)
        assert (await client.get("/health")).status_code == 200
        clock.advance(2)
        assert (await client.get("/health")).status_code == 503


async def test_snapshot_cache_limits_query_frequency(make_settings, clock):
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=fake, clock=clock) as (client, app):
        store = app.state.store
        calls = {"due": 0, "overdue": 0, "queue": 0}
        originals = (
            store.count_due_turns,
            store.overdue_turn_stats,
            store.count_pending_deliveries,
        )

        def counted(name, fn):
            def wrapper(*args, **kwargs):
                calls[name] += 1
                return fn(*args, **kwargs)

            return wrapper

        store.count_due_turns = counted("due", originals[0])
        store.overdue_turn_stats = counted("overdue", originals[1])
        store.count_pending_deliveries = counted("queue", originals[2])

        job = await submit(client)
        for _ in range(25):
            assert (await client.get("/health")).json()["poller"]["due"] == 0
        assert calls == {"due": 1, "overdue": 1, "queue": 1}
        # Due now, but the snapshot is younger than the interval: the old count stays.
        store.update_turn(store.latest_turn(job).id, next_poll_at=clock())
        clock.advance(PROGRESS_TTL_SECONDS - 1)
        assert (await client.get("/health")).json()["poller"]["due"] == 0
        assert calls["due"] == 1
        clock.advance(1)
        assert (await client.get("/health")).json()["poller"]["due"] == 1
        assert calls == {"due": 2, "overdue": 2, "queue": 2}


async def test_failing_count_query_is_degraded_without_its_text(make_settings, clock):
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=fake, clock=clock) as (client, app):

        def broken(*args, **kwargs):
            raise RuntimeError("no such table: secret_internal_name")

        app.state.store.count_due_turns = broken
        response = await client.get("/health")
        assert response.status_code == 503
        body = response.json()
        assert body["status"] == "degraded" and body["db"] == "ok"
        assert body["poller"]["due"] is None
        assert "secret_internal_name" not in response.text


async def test_a_failed_count_attempt_is_cached_too(make_settings, clock):
    # While the count queries fail, unauthenticated /health calls must not run them on
    # every request: the failure is kept for PROGRESS_TTL_SECONDS, like a snapshot.
    fake = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=fake, clock=clock) as (client, app):
        store = app.state.store
        calls = {"due": 0}
        working = store.count_due_turns

        def broken(*args, **kwargs):
            calls["due"] += 1
            raise RuntimeError("database is locked")

        store.count_due_turns = broken
        for _ in range(25):
            response = await client.get("/health")
            assert response.status_code == 503
            assert response.json()["poller"]["due"] is None
            assert response.json()["poller"]["webhook_queue"] is None
        assert calls["due"] == 1
        clock.advance(PROGRESS_TTL_SECONDS - 1)
        assert (await client.get("/health")).status_code == 503
        assert calls["due"] == 1
        clock.advance(1)  # the failure expired: one new attempt, failing again
        assert (await client.get("/health")).status_code == 503
        assert calls["due"] == 2
        # Repaired: the next attempt after the interval succeeds and is served from cache.
        store.count_due_turns = working
        clock.advance(PROGRESS_TTL_SECONDS)
        await app.state.poller.run_once()
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["poller"]["due"] == 0
