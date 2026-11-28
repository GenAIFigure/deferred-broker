import asyncio

from conftest import AUTH, Clock, running

from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState


async def drive(app, clock, seconds: float = 6 * RUN_FOR, step: float = 30) -> None:
    for _ in range(int(seconds / step)):
        clock.advance(step)
        await app.state.poller.run_once()


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


async def test_health_needs_no_auth_and_leaks_no_config(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "db": "ok"}


async def test_auth_required_everywhere_else(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        for method, path in [
            ("POST", "/jobs"),
            ("GET", "/jobs/x"),
            ("POST", "/jobs/x/cancel"),
            ("POST", "/jobs/x/continue"),
            ("GET", "/savings"),
        ]:
            response = await client.request(method, path)
            assert response.status_code == 401, path
            assert response.headers["www-authenticate"] == "Bearer"
            wrong = await client.request(method, path, headers={"Authorization": "Bearer nope"})
            assert wrong.status_code == 401
            basic = await client.request(method, path, headers={"Authorization": "Basic abc"})
            assert basic.status_code == 401


async def test_submit_returns_estimate_and_decision(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-ok", "input": "x" * 400, "deadline_hours": 10}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202
        job = response.json()
        assert job["tier"] == "8h"
        assert job["state"] == "queued"
        est = job["estimated"]
        assert est["token_estimate"]["input_tokens_per_turn"] == 100
        assert est["token_estimate"]["output_tokens_per_turn"] == 4096
        assert est["savings_pct"] == 40.0
        assert est["standard_cost_usd"] is not None
        assert job["deadline"].endswith("Z") and job["worst_case_finish"].endswith("Z")
        assert "cheapest" in job["decision"]


async def test_submit_validation(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        base = {"provider": "fake", "model": "fake-ok", "input": "hi"}
        cases = [
            ({**base}, "deadline"),
            ({**base, "tier": "8h", "deadline_hours": 4}, "fastest option is fake/soonest"),
            ({**base, "deadline": "2020-01-01T00:00:00Z"}, "not in the future"),
            ({**base, "deadline_hours": 1, "deadline": "2030-01-01T00:00:00Z"}, "not both"),
            ({**base, "provider": "openai", "tier": "2h"}, "not configured"),
            ({**base, "model": "fake-nope", "tier": "2h"}, "not available"),
            ({**base, "provider": "auto", "tier": "2h"}, "map"),
            (
                {**base, "provider": "auto", "model": {"openai": "gpt-6.2-astra"}, "tier": "2h"},
                "enabled",
            ),
            (
                {**base, "tier": "2h", "webhook_url": "https://hooks.example.com/"},
                "BROKER_WEBHOOK_SECRET",
            ),
        ]
        for body, message in cases:
            response = await client.post("/jobs", json=body, headers=AUTH)
            assert response.status_code == 422, body
            assert message in response.text, (body, response.text)
        too_many = {**base, "tier": "2h", "metadata": {str(i): "v" for i in range(17)}}
        assert (await client.post("/jobs", json=too_many, headers=AUTH)).status_code == 422
        extra = {**base, "tier": "2h", "stream": True}
        assert (await client.post("/jobs", json=extra, headers=AUTH)).status_code == 422


async def test_webhook_url_checked_at_submit(make_settings, clock):
    async def private(host, port):
        return ["10.1.2.3"]

    settings = make_settings(BROKER_WEBHOOK_SECRET="whsec_c2VjcmV0c2VjcmV0c2VjcmV0")
    async with running(settings, providers=fake(clock), clock=clock, resolver=private) as (
        client,
        _,
    ):
        base = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        for url in [
            "http://hooks.example.com/",
            "https://hooks.example.com/",
            "https://127.0.0.1/",
        ]:
            response = await client.post("/jobs", json={**base, "webhook_url": url}, headers=AUTH)
            assert response.status_code == 422, url
            assert "webhook_url rejected" in response.text


async def test_max_output_tokens_capped(make_settings, clock):
    settings = make_settings(BROKER_MAX_OUTPUT_TOKENS="256")
    async with running(settings, providers=fake(clock), clock=clock) as (client, _):
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "2h",
            "max_output_tokens": 9999,
        }
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        assert job["max_output_tokens"] == 256


async def test_full_lifecycle_and_get(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "2h",
            "metadata": {"run": "1"},
        }
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        await drive(app, clock, seconds=3 * 3600, step=300)
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        turn = view["turns"][0]
        assert turn["output_text"] == "fake output"
        assert turn["usage"]["input_tokens"] == 1000
        # 800 uncached @ 1.00, 200 cached @ 0.10, 500 output @ 4.00 per 1M; 30% off input, output
        assert turn["cost"]["standard_cost_usd"] == "0.002820"
        assert turn["cost"]["tier_cost_usd"] == "0.001980"
        assert turn["cost"]["savings_usd"] == "0.000840"
        assert view["metadata"] == {"run": "1"}
        assert (await client.get("/jobs/job_missing", headers=AUTH)).status_code == 404


async def test_tool_flow_with_continue(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-tool", "input": "hi", "tier": "soonest"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        await drive(app, clock)
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "requires_action"
        call = view["turns"][0]["tool_calls"][0]
        assert call["call_id"] == "call_fake_1"

        url = f"/jobs/{job['id']}/continue"
        both = {"input": "x", "tool_results": [{"call_id": "call_fake_1", "output": "1"}]}
        assert (await client.post(url, json=both, headers=AUTH)).status_code == 422
        assert (await client.post(url, json={}, headers=AUTH)).status_code == 422

        result = {
            "tool_results": [
                {"type": "function_call_output", "call_id": "call_fake_1", "output": "42"}
            ]
        }
        response = await client.post(url, json=result, headers=AUTH)
        assert response.status_code == 202
        assert response.json()["state"] == "queued"
        assert response.json()["tier"] == "soonest"
        await drive(app, clock)
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert [t["state"] for t in view["turns"]] == ["requires_action", "completed"]

        # completed can be continued with new input
        response = await client.post(url, json={"input": "and more"}, headers=AUTH)
        assert response.status_code == 202
        assert len(response.json()["turns"]) == 3


async def test_continue_refused_in_wrong_states(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-fail", "input": "hi", "tier": "soonest"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        url = f"/jobs/{job['id']}/continue"
        assert (await client.post(url, json={"input": "x"}, headers=AUTH)).status_code == 409
        await drive(app, clock)
        assert (await client.post(url, json={"input": "x"}, headers=AUTH)).status_code == 409
        ok = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        done = (await client.post("/jobs", json=ok, headers=AUTH)).json()
        await drive(app, clock)
        tools = {"tool_results": [{"call_id": "c", "output": "1"}]}
        response = await client.post(f"/jobs/{done['id']}/continue", json=tools, headers=AUTH)
        assert response.status_code == 409


async def test_cancel(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        response = await client.post(f"/jobs/{job['id']}/cancel", headers=AUTH)
        assert response.status_code == 200
        assert response.json()["state"] == "cancelled"
        again = await client.post(f"/jobs/{job['id']}/cancel", headers=AUTH)
        assert again.status_code == 409


async def test_cancel_race_reports_completed(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-cancel-race", "input": "hi", "tier": "2h"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        response = await client.post(f"/jobs/{job['id']}/cancel", headers=AUTH)
        assert response.json()["state"] == "completed"


async def test_savings_report(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        for tier in ("2h", "8h", "8h"):
            body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": tier}
            assert (await client.post("/jobs", json=body, headers=AUTH)).status_code == 202
        await drive(app, clock, seconds=13 * 3600, step=600)
        report = (await client.get("/savings", headers=AUTH)).json()
        assert report["price_table_date"] == "2026-11-28"
        assert "not from invoices" in report["note"]
        by_tier = {row["tier"]: row for row in report["totals"]}
        assert by_tier["8h"]["jobs"] == 2 and by_tier["8h"]["turns"] == 2
        assert by_tier["8h"]["tokens"]["input"] == 2000
        assert by_tier["8h"]["standard_cost_usd"] == "0.005640"
        assert by_tier["8h"]["savings_usd"] == "0.002240"
        later = Clock(clock() + 10).now
        from deferred_broker.api import iso

        empty = (await client.get("/savings", params={"since": iso(later)}, headers=AUTH)).json()
        assert empty["totals"] == []


async def test_health_reports_unreachable_database(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        app.state.store._conn.close()
        response = await client.get("/health")
        assert response.status_code == 503
        assert response.json() == {"status": "degraded", "db": "unreachable"}
        app.state.store._conn = __import__("sqlite3").connect(":memory:")


class SlowCancel(FakeProvider):
    """Vendor accepts the cancel but reports in_progress for a while."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.cancel_seen = False
        self.fetches_after_cancel = 0

    async def cancel(self, vendor_id):
        from deferred_broker.providers.base import TurnStatus
        from deferred_broker.states import JobState

        self.cancel_seen = True
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def fetch(self, vendor_id):
        from deferred_broker.providers.base import TurnStatus
        from deferred_broker.states import JobState

        if not self.cancel_seen:
            return await super().fetch(vendor_id)
        self.fetches_after_cancel += 1
        if self.fetches_after_cancel < 3:
            return TurnStatus(JobState.IN_PROGRESS, "in_progress")
        return TurnStatus(JobState.CANCELLED, "cancelled")


async def test_cancelling_until_vendor_confirms(make_settings, clock):
    vendor = SlowCancel(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "8h"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        response = await client.post(f"/jobs/{job['id']}/cancel", headers=AUTH)
        assert response.json()["state"] == "cancelling"
        store = app.state.store
        for _ in range(20):
            clock.advance(600)
            await app.state.poller.run_once()
            turn = store.latest_turn(job["id"])
            if turn.state.value == "cancelling":
                assert turn.next_poll_at > clock()  # backed off, not polled every scan
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "cancelled"
        assert vendor.fetches_after_cancel == 3


class SlowContinue(FakeProvider):
    """Vendor create for a follow-up takes a moment, so two calls overlap."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.creates = 0

    async def continue_(self, previous_vendor_id, request):
        self.creates += 1
        await asyncio.sleep(0.05)
        return await super().continue_(previous_vendor_id, request)


async def test_concurrent_continues_start_one_vendor_turn(make_settings, clock):
    vendor = SlowContinue(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        await drive(app, clock)
        url = f"/jobs/{job['id']}/continue"
        first, second = await asyncio.gather(
            client.post(url, json={"input": "a"}, headers=AUTH),
            client.post(url, json={"input": "b"}, headers=AUTH),
        )
        assert sorted([first.status_code, second.status_code]) == [202, 409]
        assert vendor.creates == 1
        assert len(app.state.store.turns_for_job(job["id"])) == 2


class Continuing:
    """Google-shaped stub whose every turn stops in requires_continuation."""

    name = "google"
    tiers = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def __init__(self) -> None:
        self.sent: list[int | None] = []

    async def submit(self, request):
        self.sent.append(request.max_output_tokens)
        return TurnHandle(f"v1_{len(self.sent)}", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        assert request.continuation_token == "tok"
        return await self.submit(request)

    async def fetch(self, vendor_id):
        return TurnStatus(
            JobState.REQUIRES_CONTINUATION, "requires_continuation", continuation_token="tok"
        )

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def resume_until_refused(client, app, clock, job_id: str) -> object:
    for _ in range(10):
        for turn in app.state.store.turns_for_job(job_id):
            if turn.state is JobState.QUEUED:
                app.state.store.update_turn(turn.id, next_poll_at=clock())
        await app.state.poller.run_once()
        response = await client.post(f"/jobs/{job_id}/continue", json={}, headers=AUTH)
        if response.status_code != 202:
            return response
    raise AssertionError("resume was never refused")


async def test_resume_doubles_previous_turn_and_stops_at_the_cap(make_settings, clock):
    vendor = Continuing()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": vendor}, clock=clock) as (client, app):
        body = {
            "provider": "google",
            "model": "gemini-4-argon",
            "input": "hi",
            "tier": "deferred",
            "max_output_tokens": 1000,
        }
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        refused = await resume_until_refused(client, app, clock, job["id"])
        assert vendor.sent == [1000, 2000, 4000, 4096]
        assert refused.status_code == 409
        assert "BROKER_MAX_OUTPUT_TOKENS" in refused.text
        turns = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()["turns"]
        assert [t["max_output_tokens"] for t in turns] == [1000, 2000, 4000, 4096]


async def test_resume_refused_when_first_turn_used_the_cap(make_settings, clock):
    vendor = Continuing()
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"google": vendor}, clock=clock) as (client, app):
        body = {"provider": "google", "model": "gemini-4-argon", "input": "hi", "tier": "deferred"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        refused = await resume_until_refused(client, app, clock, job["id"])
        assert vendor.sent == [4096]  # no billed resume that cannot raise the limit
        assert refused.status_code == 409
        assert "BROKER_MAX_OUTPUT_TOKENS" in refused.text


class GatedSubmit(FakeProvider):
    def __init__(self, clock, error: ProviderError | None = None) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.error = error
        self.submits = 0

    async def submit(self, request):
        self.submits += 1
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        return await super().submit(request)


def job_rows(app) -> list[tuple[str, str, str | None]]:
    rows = app.state.store._conn.execute("SELECT id, state, last_error FROM jobs").fetchall()
    return [tuple(r) for r in rows]


async def test_job_is_recorded_as_submitting_before_the_vendor_call(make_settings, clock):
    vendor = GatedSubmit(clock)
    vendor.gate.clear()
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        pending = asyncio.create_task(client.post("/jobs", json=body, headers=AUTH))
        while vendor.submits == 0:
            await asyncio.sleep(0)
        [(job_id, state, _)] = job_rows(app)
        assert state == "submitting"
        assert app.state.store.latest_turn(job_id).state is JobState.SUBMITTING
        vendor.gate.set()
        response = await pending
        assert response.status_code == 202
        assert response.json()["id"] == job_id
        assert response.json()["state"] == "queued"


async def test_vendor_rejection_is_stored_as_failed(make_settings, clock):
    vendor = GatedSubmit(
        clock, ProviderError("create failed, HTTP 400: bad model", status_code=400)
    )
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        headers = {**AUTH, "Idempotency-Key": "order-17"}
        response = await client.post("/jobs", json=body, headers=headers)
        assert response.status_code == 422
        assert "vendor rejected the request" in response.text
        [(job_id, state, error)] = job_rows(app)
        assert state == "failed" and "bad model" in error
        assert app.state.store.latest_turn(job_id).state is JobState.FAILED
        repeat = await client.post("/jobs", json=body, headers=headers)
        assert repeat.status_code == 200
        assert repeat.json()["id"] == job_id and repeat.json()["state"] == "failed"
        assert vendor.submits == 1


async def test_idempotency_key_returns_the_existing_job(make_settings, clock):
    vendor = GatedSubmit(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        _app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        headers = {**AUTH, "Idempotency-Key": "batch-1/item-1"}
        first = await client.post("/jobs", json=body, headers=headers)
        assert first.status_code == 202
        repeat = await client.post("/jobs", json=body, headers=headers)
        assert repeat.status_code == 200
        assert repeat.json()["id"] == first.json()["id"]
        other = await client.post("/jobs", json=body, headers={**AUTH, "Idempotency-Key": "x"})
        assert other.status_code == 202 and other.json()["id"] != first.json()["id"]
        assert vendor.submits == 2

        # A repeat that arrives while the first submit is still at the vendor.
        vendor.gate.clear()
        key = {**AUTH, "Idempotency-Key": "slow"}
        pending = asyncio.create_task(client.post("/jobs", json=body, headers=key))
        while vendor.submits == 2:
            await asyncio.sleep(0)
        during = await client.post("/jobs", json=body, headers=key)
        assert during.status_code == 200 and during.json()["state"] == "submitting"
        vendor.gate.set()
        assert (await pending).status_code == 202
        assert vendor.submits == 3

        too_long = {**AUTH, "Idempotency-Key": "k" * 256}
        assert (await client.post("/jobs", json=body, headers=too_long)).status_code == 422


async def test_stale_submitting_jobs_fail_at_startup(make_settings):
    from deferred_broker.poller import SUBMIT_UNKNOWN
    from deferred_broker.store import Job, Store

    clock = Clock()
    settings = make_settings()
    store = Store(settings.db_path)
    for job_id, age in (("job_old", 600.0), ("job_young", 60.0)):
        created = clock() - age
        store.insert_job(
            Job(
                id=job_id,
                provider="fake",
                model="fake-ok",
                tier="2h",
                state=JobState.SUBMITTING,
                created_at=created,
                updated_at=created,
                deadline=None,
                worst_case_finish=created + 7200,
                turns_expected=1,
                max_output_tokens=100,
                instructions=None,
                webhook_url=None,
                metadata={},
                decision_reason="test",
                estimate={},
                continuation_id=None,
                last_error=None,
            )
        )
        store.insert_turn(job_id, 1, 2.0, created, state=JobState.SUBMITTING)
    store.close()
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        old = (await client.get("/jobs/job_old", headers=AUTH)).json()
        assert old["state"] == "failed"
        assert old["last_error"] == SUBMIT_UNKNOWN
        assert old["turns"][0]["state"] == "failed"
        young = (await client.get("/jobs/job_young", headers=AUTH)).json()
        assert young["state"] == "submitting"
        clock.advance(300)
        assert app.state.poller.fail_stale_submits() == 1
        assert app.state.store.get_job("job_young").state is JobState.FAILED


async def test_webhook_url_rejection_does_not_show_the_resolved_address(make_settings, clock):
    async def private(host, port):
        return ["10.1.2.3"]

    settings = make_settings(BROKER_WEBHOOK_SECRET="whsec_c2VjcmV0c2VjcmV0c2VjcmV0")
    async with running(settings, providers=fake(clock), clock=clock, resolver=private) as (
        client,
        _,
    ):
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "2h",
            "webhook_url": "https://internal.example.com/",
        }
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422
        assert "private address" in response.text
        assert "10.1.2.3" not in response.text
