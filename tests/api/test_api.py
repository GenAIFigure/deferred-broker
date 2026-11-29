import asyncio
import base64
import json

from conftest import AUTH, Clock, running

from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState

# Every receiver has its own key (BROKER_WEBHOOK_ENDPOINTS).
HOOK_ENDPOINTS = json.dumps(
    {
        "https://hooks.example.com": "whsec_"
        + base64.b64encode(b"hooks-receiver-key-0123456789ab").decode(),
        "https://internal.example.com": "whsec_"
        + base64.b64encode(b"internal-receiver-key-01234567").decode(),
    }
)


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
        body = response.json()
        assert (body["status"], body["db"]) == ("ok", "ok")
        assert set(body) == {"status", "db", "poller"}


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
                "BROKER_WEBHOOK_ENDPOINTS",
            ),
            ({**base, "tier": "2h", "max_output_tokens": 5000}, "BROKER_MAX_OUTPUT_TOKENS (4096)"),
            (
                {**base, "provider": "auto", "model": {"fake": "fake-ok"}, "tools": []},
                "name a provider",
            ),
            (
                {**base, "provider": "auto", "model": {"fake": "fake-ok"}, "vendor_options": {}},
                "name a provider",
            ),
            ({**base, "tier": "2h", "vendor_options": {"temperature": 0}}, "allowed: none"),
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

    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=HOOK_ENDPOINTS)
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
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "soonest",
            "max_output_tokens": 9999,
        }
        refused = await client.post("/jobs", json=body, headers=AUTH)
        assert refused.status_code == 422
        assert "BROKER_MAX_OUTPUT_TOKENS (256)" in refused.text
        assert app.state.store.list_jobs() == []  # nothing stored, nothing sent
        at_cap = await client.post("/jobs", json={**body, "max_output_tokens": 256}, headers=AUTH)
        assert at_cap.status_code == 202 and at_cap.json()["max_output_tokens"] == 256
        omitted = {k: v for k, v in body.items() if k != "max_output_tokens"}
        job = (await client.post("/jobs", json=omitted, headers=AUTH)).json()
        assert job["max_output_tokens"] == 256

        await drive(app, clock)
        url = f"/jobs/{job['id']}/continue"
        over = await client.post(
            url, json={"after_turn": 1, "input": "x", "max_output_tokens": 257}, headers=AUTH
        )
        assert over.status_code == 422
        assert "BROKER_MAX_OUTPUT_TOKENS (256)" in over.text
        assert len(app.state.store.turns_for_job(job["id"])) == 1
        ok = await client.post(
            url, json={"after_turn": 1, "input": "x", "max_output_tokens": 100}, headers=AUTH
        )
        assert ok.status_code == 202 and ok.json()["turns"][1]["max_output_tokens"] == 100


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
        both = {
            "after_turn": 1,
            "input": "x",
            "tool_results": [{"call_id": "call_fake_1", "output": "1"}],
        }
        assert (await client.post(url, json=both, headers=AUTH)).status_code == 422
        neither = await client.post(url, json={"after_turn": 1}, headers=AUTH)
        assert neither.status_code == 422 and "either input or tool_results" in neither.text

        result = {
            "after_turn": 1,
            "tool_results": [
                {"type": "function_call_output", "call_id": "call_fake_1", "output": "42"}
            ],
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
        response = await client.post(url, json={"after_turn": 2, "input": "and more"}, headers=AUTH)
        assert response.status_code == 202
        assert len(response.json()["turns"]) == 3


async def test_continue_refused_in_wrong_states(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-fail", "input": "hi", "tier": "soonest"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        url = f"/jobs/{job['id']}/continue"
        more = {"after_turn": 1, "input": "x"}
        assert (await client.post(url, json=more, headers=AUTH)).status_code == 409
        await drive(app, clock)
        assert (await client.post(url, json=more, headers=AUTH)).status_code == 409
        ok = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        done = (await client.post("/jobs", json=ok, headers=AUTH)).json()
        await drive(app, clock)
        tools = {"after_turn": 1, "tool_results": [{"call_id": "c", "output": "1"}]}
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
        # since counts whole UTC days (the savings ledger), so take the next day's start.
        later = Clock((clock() // 86400 + 1) * 86400).now
        from deferred_broker.api import iso

        empty = (await client.get("/savings", params={"since": iso(later)}, headers=AUTH)).json()
        assert empty["totals"] == []


async def test_health_reports_unreachable_database(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        app.state.store._conn.close()
        response = await client.get("/health")
        assert response.status_code == 503
        body = response.json()
        assert (body["status"], body["db"]) == ("degraded", "unreachable")
        assert body["poller"]["due"] is None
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
            client.post(url, json={"after_turn": 1, "input": "a"}, headers=AUTH),
            client.post(url, json={"after_turn": 1, "input": "b"}, headers=AUTH),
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
        latest = app.state.store.latest_turn(job_id).seq
        resume = {"after_turn": latest}
        response = await client.post(f"/jobs/{job_id}/continue", json=resume, headers=AUTH)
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
        # A definite refusal releases the key: the failed job stays, without the key.
        assert app.state.store.get_job(job_id).idempotency_key is None

        vendor.error = None
        retry = await client.post("/jobs", json=body, headers=headers)
        assert retry.status_code == 202
        assert retry.json()["id"] != job_id and retry.json()["state"] == "queued"
        assert vendor.submits == 2
        assert len(job_rows(app)) == 2
        repeat = await client.post("/jobs", json=body, headers=headers)
        assert repeat.status_code == 200 and repeat.json()["id"] == retry.json()["id"]
        assert vendor.submits == 2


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
    import dataclasses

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
        # No age test: at startup a job one minute old lost its submit just the same.
        young = (await client.get("/jobs/job_young", headers=AUTH)).json()
        assert young["state"] == "failed"
        assert young["last_error"] == SUBMIT_UNKNOWN
        # While running, the poller never sweeps: a submit in flight is in submitting too.
        app.state.store.insert_job(
            dataclasses.replace(
                app.state.store.get_job("job_old"),
                id="job_live",
                state=JobState.SUBMITTING,
                last_error=None,
            )
        )
        clock.advance(3600)
        await app.state.poller.run_once()
        assert app.state.store.get_job("job_live").state is JobState.SUBMITTING


async def test_webhook_url_rejection_does_not_show_the_resolved_address(make_settings, clock):
    async def private(host, port):
        return ["10.1.2.3"]

    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=HOOK_ENDPOINTS)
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


class GatedContinue(FakeProvider):
    """Follow-up create that waits on a gate and can fail."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.error: ProviderError | None = None
        self.creates = 0

    async def continue_(self, previous_vendor_id, request):
        self.creates += 1
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        return await super().continue_(previous_vendor_id, request)


async def completed_job(client, app, clock) -> str:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
    await drive(app, clock)
    return job_id


async def test_continue_records_a_submitting_turn_before_the_vendor_call(make_settings, clock):
    vendor = GatedContinue(clock)
    vendor.gate.clear()
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        more = {"after_turn": 1, "input": "more"}
        pending = asyncio.create_task(client.post(url, json=more, headers=AUTH))
        while vendor.creates == 0:
            await asyncio.sleep(0)
        turns = app.state.store.turns_for_job(job_id)
        assert [(t.seq, t.state) for t in turns] == [
            (1, JobState.COMPLETED),
            (2, JobState.SUBMITTING),
        ]
        assert turns[1].vendor_id is None
        during = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert during["state"] == "completed"
        assert during["turns"][1]["state"] == "submitting"
        vendor.gate.set()
        response = await pending
        assert response.status_code == 202
        assert [t["state"] for t in response.json()["turns"]] == ["completed", "queued"]
        assert response.json()["turns"][1]["vendor_id"] is not None


async def test_continue_rejected_by_the_vendor_keeps_the_job_continuable(make_settings, clock):
    vendor = GatedContinue(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        vendor.error = ProviderError("create failed, HTTP 400: bad input", status_code=400)
        refused = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert refused.status_code == 422
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert [t["state"] for t in view["turns"]] == ["completed", "failed"]
        assert "bad input" in view["turns"][1]["error"]

        # The failed attempt is the latest turn now: the same request again is stale, and
        # the caller names the failed turn to continue. It has no vendor id, so the next
        # continue chains on turn 1.
        vendor.error = None
        stale = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert stale.status_code == 409 and vendor.creates == 1
        again = await client.post(url, json={"after_turn": 2, "input": "more"}, headers=AUTH)
        assert again.status_code == 202
        assert [t["seq"] for t in again.json()["turns"]] == [1, 2, 3]
        assert [t["state"] for t in again.json()["turns"]] == ["completed", "failed", "queued"]
        await drive(app, clock)
        done = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert done["state"] == "completed" and done["turns"][2]["state"] == "completed"


async def test_stale_followup_fails_the_turn_and_notes_the_job(make_settings):
    from deferred_broker.poller import FOLLOWUP_UNKNOWN

    clock = Clock()
    settings = make_settings()
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        # A broker stop during the follow-up create leaves this row behind.
        app.state.store.insert_turn(job_id, 2, 0.5, clock(), state=JobState.SUBMITTING)
    # Restarted at once: the startup sweep has no age test.
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert view["last_error"] == FOLLOWUP_UNKNOWN
        assert [t["state"] for t in view["turns"]] == ["completed", "failed"]
        retry = {"after_turn": 2, "input": "x"}
        # The vendor may have accepted turn 2: continuing past it needs the caller's
        # explicit acceptance of that risk.
        refused = await client.post(f"/jobs/{job_id}/continue", json=retry, headers=AUTH)
        assert refused.status_code == 409 and "accept_unknown_outcome" in refused.text
        accepted = {**retry, "accept_unknown_outcome": True}
        again = await client.post(f"/jobs/{job_id}/continue", json=accepted, headers=AUTH)
        assert again.status_code == 202
        assert again.json()["last_error"] is None


async def test_a_hanging_vendor_create_is_abandoned_as_outcome_unknown(
    make_settings, clock, monkeypatch
):
    from deferred_broker import api

    monkeypatch.setattr(api, "CREATE_CALL_LIMIT_SECONDS", 0.05)
    vendor = GatedContinue(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        job_id = await completed_job(client, app, clock)
        vendor.gate.clear()
        more = {"after_turn": 1, "input": "x"}
        response = await client.post(f"/jobs/{job_id}/continue", json=more, headers=AUTH)
        assert response.status_code == 502
        assert "outcome unknown" in response.text
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert view["turns"][1]["state"] == "failed"
        vendor.gate.set()


class HangingCancel(FakeProvider):
    def __init__(self, clock, delay: float) -> None:
        super().__init__(speed=1, clock=clock)
        self.delay = delay

    async def cancel(self, vendor_id):
        await asyncio.sleep(self.delay)
        return await super().cancel(vendor_id)


async def test_a_slow_cancel_is_bounded_and_does_not_stall_the_poller(
    make_settings, clock, monkeypatch
):
    import time

    from deferred_broker import api

    monkeypatch.setattr(api, "CANCEL_CALL_LIMIT_SECONDS", 0.5)
    vendor = HangingCancel(clock, delay=5.0)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        a = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        b = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        clock.advance(3600)  # both turns are due and done at the vendor
        cancel = asyncio.create_task(client.post(f"/jobs/{a}/cancel", headers=AUTH))
        await asyncio.sleep(0.05)  # the cancel holds job a's lock
        started = time.monotonic()
        await app.state.poller.run_once()
        assert time.monotonic() - started < 0.4
        assert (await client.get(f"/jobs/{b}", headers=AUTH)).json()["state"] == "completed"
        assert (await client.get(f"/jobs/{a}", headers=AUTH)).json()["state"] == "queued"
        response = await cancel
        assert response.status_code == 502
        assert "did not answer within" in response.text
        clock.advance(10)
        await app.state.poller.run_once()
        assert (await client.get(f"/jobs/{a}", headers=AUTH)).json()["state"] == "completed"


async def test_a_refused_follow_up_does_not_mark_a_waiting_job_late(make_settings, clock):
    vendor = GatedContinue(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-tool", "input": "hi", "deadline_hours": 1}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        await drive(app, clock, seconds=600)
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "requires_action" and view["deadline_missed"] is False
        clock.advance(3600)  # the caller answers after the deadline
        vendor.error = ProviderError("create failed, HTTP 400: no", status_code=400)
        result = {"after_turn": 1, "tool_results": [{"call_id": "call_fake_1", "output": "x"}]}
        refused = await client.post(f"/jobs/{job_id}/continue", json=result, headers=AUTH)
        assert refused.status_code == 422
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "requires_action" and view["deadline_missed"] is False
        listed = (await client.get("/jobs", headers=AUTH)).json()["jobs"]
        assert [j["deadline_missed"] for j in listed if j["id"] == job_id] == [False]


async def test_inbound_poke_for_a_finished_turn_does_not_wait_for_the_job_lock(
    make_settings, clock
):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        turn = app.state.store.latest_turn(job_id)
        async with app.state.poller.locks.hold(job_id):  # a continue or cancel in flight
            await asyncio.wait_for(app.state.poller.poke(turn), timeout=0.5)
