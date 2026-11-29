"""Through the app: encoded separators in webhook URLs, replay wording after an unknown
outcome, tool credentials, the Host check and the healthcheck, undiscounted tiers in
/savings, HEAD /health, best-effort overdue and the submit DNS timeout."""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json

import httpx
from conftest import AUTH, running

from deferred_broker.api import ContinueJob, _continue_digest
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState

KEY_A = "whsec_" + base64.b64encode(b"webhook-receiver-a-0123456789abc").decode()
KEY_B = "whsec_" + base64.b64encode(b"webhook-receiver-b-0123456789abc").decode()
ENDPOINTS = json.dumps({"https://hooks.example.com/a": KEY_A, "https://hooks.example.com/b": KEY_B})
BASE = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


async def drive(app, clock, seconds: float = 6 * RUN_FOR, step: float = 30) -> None:
    for _ in range(int(seconds / step)):
        clock.advance(step)
        await app.state.poller.run_once()


async def finished_job(client, app, clock, **extra) -> str:
    response = await client.post("/jobs", json={**BASE, **extra}, headers=AUTH)
    assert response.status_code == 202, response.text
    job_id = response.json()["id"]
    await drive(app, clock)
    return job_id


# Encoded separators in webhook URLs


async def test_encoded_separators_in_a_webhook_path_are_refused_at_submit(make_settings, clock):
    seen: list[bytes] = []

    def receiver(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.raw_path)
        return httpx.Response(200)

    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS)
    hooks = httpx.AsyncClient(transport=httpx.MockTransport(receiver))
    async with running(settings, providers=fake(clock), clock=clock, webhook_client=hooks) as (
        client,
        app,
    ):
        for url in (
            "https://hooks.example.com/a/..%2Fb",
            "https://hooks.example.com/a/x%2F..%2F..%2Fb",
            "https://hooks.example.com/a/..%5cb",
            "https://hooks.example.com/a/..\\b",
        ):
            body = {**BASE, "webhook_url": url}
            response = await client.post("/jobs", json=body, headers=AUTH)
            assert response.status_code == 422, (url, response.text)
            assert "backslash" in response.json()["detail"], url
        assert (await client.get("/jobs", headers=AUTH)).json()["jobs"] == []
        # Control: a plain path under the prefix is accepted and delivered as sent.
        await finished_job(client, app, clock, webhook_url="https://hooks.example.com/a/in")
        await app.state.webhooks.run_once()
        assert seen == [b"/a/in"]


# Replay wording after an unknown outcome


class Vendor(FakeProvider):
    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.error: ProviderError | None = None

    async def continue_(self, previous_vendor_id, request):
        if self.error is not None:
            raise self.error
        return await super().continue_(previous_vendor_id, request)


async def test_a_replayed_key_after_an_unknown_outcome_never_says_it_was_not_accepted(
    make_settings, clock
):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await finished_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        headers = {**AUTH, "Idempotency-Key": "unknown-1"}
        body = {"after_turn": 1, "input": "x"}
        vendor.error = ProviderError("create outcome unknown (timeout)", outcome_unknown=True)
        assert (await client.post(url, json=body, headers=headers)).status_code == 502
        replay = await client.post(url, json=body, headers=headers)
        assert replay.status_code == 409
        detail = replay.json()["detail"]
        assert "before the vendor accepted it" not in detail
        assert "refused" not in detail
        assert "without a vendor id the broker could record" in detail
        assert "the vendor may have started and billed it" in detail
        assert "after_turn 2 with a new Idempotency-Key" in detail


async def test_a_replayed_key_after_a_refusal_says_the_vendor_refused(make_settings, clock):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await finished_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        headers = {**AUTH, "Idempotency-Key": "refused-1"}
        body = {"after_turn": 1, "input": "x"}
        vendor.error = ProviderError("create failed, HTTP 400: bad input", status_code=400)
        assert (await client.post(url, json=body, headers=headers)).status_code == 422
        replay = await client.post(url, json=body, headers=headers)
        assert replay.status_code == 409
        detail = replay.json()["detail"]
        assert "is turn 2, which the vendor refused, so it started nothing" in detail
        assert "may have started" not in detail


async def test_a_replayed_key_after_a_stop_during_the_call_is_unknown(make_settings, clock):
    settings = make_settings()
    body = {"after_turn": 1, "input": "x"}
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        job_id = await finished_job(client, app, clock)
        # A stop during the vendor call leaves only the reservation.
        app.state.store.insert_turn(
            job_id,
            2,
            0.0,
            clock(),
            state=JobState.SUBMITTING,
            max_output_tokens=16,
            idempotency_key="stranded-1",
            after_seq=1,
            request_hash=_continue_digest(ContinueJob(**body)),
        )
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        turn = app.state.store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.vendor_id) == (2, JobState.FAILED, None)
        headers = {**AUTH, "Idempotency-Key": "stranded-1"}
        replay = await client.post(f"/jobs/{job_id}/continue", json=body, headers=headers)
        assert replay.status_code == 409, replay.text
        detail = replay.json()["detail"]
        assert "without a vendor id the broker could record" in detail
        assert "refused" not in detail and "before the vendor accepted it" not in detail


# Tool credential carriers and schema key spellings


async def test_new_credential_carriers_are_refused_and_schemas_in_camel_case_accepted(
    make_settings, clock
):
    secret = "SENTINEL-carrier-0123456789"
    mcp = {"type": "mcp", "server_label": "wiki", "server_url": "https://mcp.example.com/sse"}
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        for tool, path in [
            ({**mcp, "key": secret}, "tools[0].key"),
            ({**mcp, "server_url": f"https://m.example/sse?X-Goog-Signature={secret}"}, None),
            ({**mcp, "server_url": f"https://m.example/sse?jwt={secret}"}, None),
            ({**mcp, "server_urls": [f"https://m.example/sse?token={secret}"]}, None),
            ({**mcp, "server": f"https://u:{secret}@m.example/sse"}, "tools[0].server"),
        ]:
            response = await client.post("/jobs", json={**BASE, "tools": [tool]}, headers=AUTH)
            assert response.status_code == 422, (tool, response.text)
            detail = response.json()["detail"]
            assert secret not in response.text
            assert (path or "tools[0].server_url") in detail or "server_urls[0]" in detail
        declaration = {
            "type": "function",
            "name": "login",
            "parametersJsonSchema": {
                "type": "object",
                "properties": {"password": {"type": "string"}, "token": {"type": "string"}},
            },
            "responseJsonSchema": {"type": "object", "properties": {"key": {"type": "string"}}},
        }
        accepted = await client.post("/jobs", json={**BASE, "tools": [declaration]}, headers=AUTH)
        assert accepted.status_code == 202, accepted.text
        view = (await client.get(f"/jobs/{accepted.json()['id']}", headers=AUTH)).json()
        assert view["tools"] == [declaration]


# /health


async def test_health_answers_the_image_healthcheck_with_trusted_hosts_set(make_settings, clock):
    settings = make_settings(BROKER_TRUSTED_HOSTS="broker.example.com")
    async with running(settings, providers=fake(clock), clock=clock) as (client, _):
        for method in ("GET", "HEAD"):
            response = await client.request(method, "http://127.0.0.1:8080/health")
            assert response.status_code == 200, method
        # Everything else still checks the Host.
        foreign = await client.get("http://127.0.0.1:8080/jobs", headers=AUTH)
        assert foreign.status_code == 400
        post = await client.post("http://127.0.0.1:8080/health")
        assert post.status_code == 400
        assert (await client.get("http://broker.example.com/jobs", headers=AUTH)).status_code == 200


async def test_head_health_has_the_get_status_and_headers_without_a_body(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        get = await client.get("/health")
        head = await client.head("/health")
        assert (head.status_code, get.status_code) == (200, 200)
        assert head.content == b""
        assert head.headers["content-type"] == get.headers["content-type"]
        assert head.headers["content-length"] == get.headers["content-length"]


# Undiscounted tiers in /savings


class NoTierName(FakeProvider):
    """A vendor whose responses name no service tier, or another one."""

    def __init__(self, clock, vendor_tier: str | None) -> None:
        super().__init__(speed=1, clock=clock)
        self.vendor_tier = vendor_tier

    async def fetch(self, vendor_id):
        status = await super().fetch(vendor_id)
        return dataclasses.replace(status, vendor_tier=self.vendor_tier)


async def test_undiscounted_turns_stay_in_the_savings_totals(make_settings, clock):
    vendor = NoTierName(clock, None)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        for tier in ("soonest", "standard", "soonest"):
            await finished_job(client, app, clock, tier=tier)
        # A discounted tier keeps the strict match: no vendor tier, unconfirmed.
        await finished_job(client, app, clock, tier="2h")
        report = (await client.get("/savings", headers=AUTH)).json()
        totals = {f"{row['provider']}/{row['tier']}": row for row in report["totals"]}
        assert sorted(totals) == ["fake/soonest", "fake/standard"]
        soonest = totals["fake/soonest"]
        assert (soonest["jobs"], soonest["turns"]) == (2, 2)
        assert soonest["tokens"]["input"] > 0 and soonest["tokens"]["output"] > 0
        assert soonest["savings_usd"] == "0.000000"
        assert (totals["fake/standard"]["jobs"], totals["fake/standard"]["turns"]) == (1, 1)
        unconfirmed = {f"{row['provider']}/{row['tier']}": row for row in report["unconfirmed"]}
        assert sorted(unconfirmed) == ["fake/2h"]
        assert unconfirmed["fake/2h"]["unconfirmed_turns"] == 1
        assert "confirmed from a response that names no tier" in report["note"]


async def test_an_undiscounted_turn_shows_as_confirmed_in_job_detail(make_settings, clock):
    # Confirmed without a vendor tier; a named tier other than the priced one is not.
    for served, billing in ((None, "confirmed"), ("priority", "unconfirmed")):
        vendor = NoTierName(clock, served)
        async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
            client,
            app,
        ):
            job_id = await finished_job(client, app, clock, tier="standard")
            (turn,) = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()["turns"]
            assert (turn["vendor_tier"], turn["billing"]) == (served, billing)


# Best effort is never overdue; a DNS timeout is 503


async def test_a_best_effort_turn_is_never_overdue(make_settings, clock):
    settings = make_settings(BROKER_OVERDUE_GRACE_SECONDS="60")
    async with running(settings, providers=fake(clock), clock=clock) as (client, app):
        best_effort = (
            await client.post("/jobs", json={**BASE, "model": "fake-expire"}, headers=AUTH)
        ).json()["id"]
        window = (
            await client.post(
                "/jobs", json={**BASE, "model": "fake-slow", "tier": "2h"}, headers=AUTH
            )
        ).json()["id"]
        # 0.9 h: well past 0 h + 60 s grace, and the best-effort turn is still running.
        await drive(app, clock, seconds=0.9 * 3600, step=300)
        slow = (await client.get(f"/jobs/{best_effort}", headers=AUTH)).json()
        assert slow["state"] == "in_progress"
        assert (slow["overdue"], slow["deadline_missed"]) == (False, False)
        assert slow["turns"][-1]["overdue"] is False
        listed = (await client.get("/jobs", headers=AUTH)).json()["jobs"]
        assert {job["id"]: job["overdue"] for job in listed}[best_effort] is False
        clock.advance(5)
        assert (await client.get("/health")).json()["poller"]["overdue"] == 0
        # Control: a tier with a target still goes overdue (2 h + 60 s).
        await drive(app, clock, seconds=1.6 * 3600, step=300)
        timed = (await client.get(f"/jobs/{window}", headers=AUTH)).json()
        assert (timed["state"], timed["overdue"]) == ("in_progress", True)
        clock.advance(5)
        assert (await client.get("/health")).json()["poller"]["overdue"] == 1


async def test_a_dns_timeout_at_submit_is_a_503_with_retry_after(make_settings, clock):
    async def slow(host, port):
        await asyncio.sleep(3600)
        return []

    settings = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS, BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS="0.05"
    )
    async with running(settings, providers=fake(clock), clock=clock, resolver=slow) as (client, _):
        body = {**BASE, "webhook_url": "https://hooks.example.com/a/in"}
        response = await asyncio.wait_for(client.post("/jobs", json=body, headers=AUTH), 5)
        assert response.status_code == 503
        assert response.headers["retry-after"] == "5"
        assert "retry later" in response.json()["detail"]
