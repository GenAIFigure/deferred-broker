import asyncio

import pytest
from conftest import AUTH, Clock, running

from deferred_broker.poller import Poller
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState


def poller_with(settings, rand: float) -> Poller:
    return Poller(None, {}, settings, None, clock=lambda: 0.0, rand=lambda: rand)  # type: ignore[arg-type]


def test_backoff_grows_and_caps(make_settings):
    p = poller_with(make_settings(), rand=1.0)
    assert [p.delay(n, 0, 1.0) for n in range(4)] == [5, 10, 20, 40]
    assert p.delay(20, 0, 1.0) == 900


def test_backoff_respects_window_size(make_settings):
    p = poller_with(make_settings(), rand=1.0)
    assert p.delay(0, 8, 1.0) == 8 * 3600 * 0.01  # 288 s, not 5 s
    assert p.delay(0, 24, 1.0) == 864
    assert p.delay(0, 2, 1.0) == 72


def test_jitter_and_time_scale(make_settings):
    low = poller_with(make_settings(), rand=0.0)
    assert low.delay(0, 0, 1.0) == 2.5
    assert low.delay(0, 0, 10.0) == 0.25


def test_configurable_backoff(make_settings):
    s = make_settings(
        BROKER_POLL_START_SECONDS="1", BROKER_POLL_FACTOR="3", BROKER_POLL_CAP_SECONDS="20"
    )
    p = poller_with(s, rand=1.0)
    assert [p.delay(n, 0, 1.0) for n in range(4)] == [1, 3, 9, 20]


async def submit(client, model="fake-ok", tier="2h", **extra):
    body = {"provider": "fake", "model": model, "input": "hello", "tier": tier, **extra}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()


async def test_turn_progresses_to_completed(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        job = await submit(client, tier="soonest")
        poller = app.state.poller
        states = []
        for _ in range(40):
            clock.advance(30)
            await poller.run_once()
            states.append((await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()["state"])
        assert "in_progress" in states
        assert states[-1] == "completed"


async def test_window_job_is_not_polled_early(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        job = await submit(client, tier="8h")
        turn = app.state.store.latest_turn(job["id"])
        assert turn.next_poll_at - clock() >= 8 * 3600 * 0.01 * 0.5
        assert await app.state.poller.run_once() == 0


class BrokenFetch(FakeProvider):
    def __init__(self, clock, error: Exception) -> None:
        super().__init__(speed=1, clock=clock)
        self.error = error
        self.calls = 0

    async def fetch(self, vendor_id: str):
        self.calls += 1
        raise self.error


async def test_fetch_errors_never_crash_the_loop(make_settings, clock, tmp_path):
    for n, error in enumerate((ProviderError("vendor down", status_code=503), RuntimeError("bug"))):
        broken = BrokenFetch(clock, error)
        settings = make_settings(BROKER_DB_PATH=str(tmp_path / f"db{n}.sqlite"))
        async with running(settings, providers={"fake": broken}, clock=clock) as (
            client,
            app,
        ):
            job = await submit(client, tier="soonest")
            for _ in range(3):
                clock.advance(10_000)
                await app.state.poller.run_once()
            turn = app.state.store.latest_turn(job["id"])
            assert broken.calls == 3
            assert turn.state is JobState.QUEUED
            assert turn.poll_attempts == 3
            assert turn.next_poll_at > clock()


async def test_overdue_flag_while_vendor_keeps_working(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    settings = make_settings(BROKER_OVERDUE_GRACE_SECONDS="600")
    async with running(settings, providers={"fake": fake}, clock=clock) as (client, app):
        job = await submit(client, model="fake-slow", tier="2h")
        poller = app.state.poller
        clock.advance(2 * 3600 + 601)
        await poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "in_progress"
        assert view["overdue"] is True
        clock.advance(3600)
        await poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert view["overdue"] is True


async def test_restart_survival(make_settings):
    clock = Clock()
    settings = make_settings()
    async with running(
        settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, _app):
        job = await submit(client, tier="soonest")
    # A new process: new app, new provider instance, same database file.
    clock.advance(3600)
    async with running(
        settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        assert await app.state.poller.run_once() == 1
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert view["turns"][0]["usage"]["input_tokens"] == 1000


async def test_repeated_vendor_404_fails_the_job_and_fires_the_webhook(make_settings, clock):
    gone = BrokenFetch(clock, ProviderError("fetch failed, HTTP 404: not_found", status_code=404))
    settings = make_settings(
        BROKER_POLL_MAX_NOT_FOUND="3", BROKER_WEBHOOK_SECRET="whsec_c2VjcmV0c2VjcmV0c2VjcmV0"
    )
    async with running(settings, providers={"fake": gone}, clock=clock) as (client, app):
        job = await submit(client, tier="deferred", webhook_url="https://hooks.example.com/b")
        views = []
        for _ in range(5):
            clock.advance(86_400)
            await app.state.poller.run_once()
            views.append((await client.get(f"/jobs/{job['id']}", headers=AUTH)).json())
        assert views[0]["state"] == "queued"
        assert "HTTP 404" in views[0]["last_error"]  # visible after the first failure
        assert views[2]["state"] == "failed"
        assert "404 for this turn 3 times in a row" in views[2]["last_error"]
        assert views[2]["turns"][0]["state"] == "failed"
        assert views[2]["turns"][0]["next_poll_at"] is None
        assert gone.calls == 3  # no polling after the turn failed
        deliveries = app.state.store.deliveries_for_job(job["id"])
        assert [d.event_type for d in deliveries] == ["job.failed"]


async def test_other_fetch_errors_keep_polling_but_show_error_and_overdue(make_settings, clock):
    down = BrokenFetch(clock, ProviderError("fetch failed, HTTP 401: invalid key", status_code=401))
    settings = make_settings(BROKER_OVERDUE_GRACE_SECONDS="600")
    async with running(settings, providers={"fake": down}, clock=clock) as (client, app):
        job = await submit(client, tier="2h")
        for _ in range(8):
            clock.advance(3600)
            await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "queued"
        assert view["overdue"] is True
        assert "HTTP 401" in view["last_error"]
        assert "8 consecutive fetch failure(s)" in view["last_error"]
        turn = app.state.store.latest_turn(job["id"])
        assert turn.fetch_failures == 8 and turn.next_poll_at > clock()

        # Recovery clears the error.
        down.error = None
        down.fetch = FakeProvider.fetch.__get__(down)  # type: ignore[method-assign]
        clock.advance(3600)
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert view["last_error"] is None
        assert app.state.store.latest_turn(job["id"]).fetch_failures == 0


def test_backoff_survives_any_attempt_count(make_settings):
    p = poller_with(make_settings(), rand=1.0)
    assert p.delay(1024, 0, 1.0) == 900  # 2.0**1024 overflows a float
    assert p.delay(10**9, 0, 1.0) == 900
    steep = poller_with(make_settings(BROKER_POLL_FACTOR="1000000"), rand=1.0)
    assert steep.delay(200, 0, 1.0) == 900
    flat = poller_with(make_settings(BROKER_POLL_FACTOR="1"), rand=1.0)
    assert flat.delay(10**9, 0, 1.0) == 5


async def test_huge_attempt_count_still_moves_the_next_poll(make_settings, clock):
    down = BrokenFetch(clock, ProviderError("fetch failed, HTTP 503", status_code=503))
    async with running(make_settings(), providers={"fake": down}, clock=clock) as (client, app):
        job = await submit(client, tier="soonest")
        store = app.state.store
        turn = store.latest_turn(job["id"])
        store.update_turn(turn.id, poll_attempts=1023, next_poll_at=clock())
        await app.state.poller.run_once()
        assert store.latest_turn(job["id"]).next_poll_at >= clock() + 450
        assert await app.state.poller.run_once() == 0


async def test_unexpected_poll_error_pushes_the_turn_out_by_the_cap(make_settings, clock):
    fake = FakeProvider(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": fake}, clock=clock) as (client, app):
        job = await submit(client, tier="soonest")
        poller = app.state.poller

        def bug(*args, **kwargs):
            raise RuntimeError("bug in apply")

        poller.apply = bug
        clock.advance(10)
        assert await poller.run_once() == 1
        turn = app.state.store.latest_turn(job["id"])
        assert turn.next_poll_at == clock() + 900
        for _ in range(5):
            clock.advance(1)
            assert await poller.run_once() == 0  # no poll on every scan


async def test_repeated_fetch_failures_fail_the_job_and_fire_the_webhook(make_settings, clock):
    down = BrokenFetch(clock, ProviderError("fetch failed, HTTP 401: invalid key", status_code=401))
    settings = make_settings(
        BROKER_POLL_MAX_FETCH_FAILURES="3", BROKER_WEBHOOK_SECRET="whsec_c2VjcmV0c2VjcmV0c2VjcmV0"
    )
    async with running(settings, providers={"fake": down}, clock=clock) as (client, app):
        job = await submit(client, tier="2h", webhook_url="https://hooks.example.com/b")
        views = []
        for _ in range(4):
            clock.advance(3600)
            await app.state.poller.run_once()
            views.append((await client.get(f"/jobs/{job['id']}", headers=AUTH)).json())
        assert views[1]["state"] == "queued"
        assert views[2]["state"] == "failed"
        error = views[2]["last_error"]
        assert "3 consecutive fetches of this turn failed" in error
        assert "BROKER_POLL_MAX_FETCH_FAILURES=3" in error
        assert "HTTP 401: invalid key" in error
        assert views[2]["turns"][0]["state"] == "failed"
        assert views[2]["turns"][0]["next_poll_at"] is None
        assert down.calls == 3
        deliveries = app.state.store.deliveries_for_job(job["id"])
        assert [d.event_type for d in deliveries] == ["job.failed"]


async def test_missing_provider_is_shown_on_the_job_and_cleared_later(make_settings, clock):
    settings = make_settings()
    async with running(
        settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (
        client,
        _app,
    ):
        job = await submit(client, tier="soonest")
    clock.advance(10)
    async with running(settings, providers={}, clock=clock) as (client, app):
        assert await app.state.poller.run_once() == 1
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "queued"
        assert "provider 'fake' is not configured" in view["last_error"]
        assert app.state.store.latest_turn(job["id"]).next_poll_at == clock() + 900
    clock.advance(901)
    async with running(
        settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (
        client,
        app,
    ):
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert view["last_error"] is None


class HangingFetch(FakeProvider):
    async def fetch(self, vendor_id: str):
        await asyncio.Event().wait()
        raise AssertionError("unreachable")


async def test_fetch_has_a_total_time_limit(make_settings, clock, monkeypatch):
    from deferred_broker import poller as poller_module

    monkeypatch.setattr(poller_module, "FETCH_CALL_LIMIT_SECONDS", 0.05)
    hanging = HangingFetch(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": hanging}, clock=clock) as (client, app):
        job = await submit(client, tier="soonest")
        clock.advance(10)
        await asyncio.wait_for(app.state.poller.run_once(), timeout=5)
        turn = app.state.store.latest_turn(job["id"])
        assert turn.fetch_failures == 1 and turn.next_poll_at > clock()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert "fetch did not finish within 0.05 s" in view["last_error"]


@pytest.mark.parametrize("value", ["ya29.with space", "ya29.line\nbreak", "ya29.café"])
async def test_unusable_static_token_says_nothing_was_sent(value):
    from pydantic import SecretStr

    from deferred_broker.providers.google import StaticToken

    with pytest.raises(ProviderError) as caught:
        await StaticToken(SecretStr(value)).token()
    assert "nothing was sent" in caught.value.message
    assert not caught.value.outcome_unknown
    assert value not in caught.value.message


async def test_adc_refresh_failure_says_nothing_was_sent(monkeypatch):
    import importlib
    import types

    from deferred_broker.providers import google

    class Refusing:
        valid = False
        token = None

        def refresh(self, request):
            raise ValueError("invalid_grant: ya29.leaked-credential-detail")

    auth = types.SimpleNamespace(default=lambda scopes: (Refusing(), "proj"))
    transport = types.SimpleNamespace(Request=lambda: object())
    modules = {"google.auth": auth, "google.auth.transport.requests": transport}
    monkeypatch.setattr(importlib, "import_module", lambda name: modules[name])
    with pytest.raises(ProviderError) as caught:
        await google.AdcToken().token()
    assert caught.value.message == (
        "Google ADC token refresh failed (ValueError); nothing was sent to the vendor"
    )
    assert not caught.value.outcome_unknown
