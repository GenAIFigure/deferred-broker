"""Edge checks through the app: tool credentials, early method and body limits, bounded
submit DNS, and the Host header."""

import asyncio
import base64
import json

from conftest import AUTH, TOKEN, running

from deferred_broker.guard import RequestGuard
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Job

SENTINEL = "SENTINEL-mcp-oauth-0123456789"
HOOK_KEY = "whsec_" + base64.b64encode(b"edge-receiver-key-0123456789abcd").decode()
ENDPOINTS = json.dumps({"https://hooks.example.com": HOOK_KEY})
BASE = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
MCP = {"type": "mcp", "server_label": "wiki", "server_url": "https://mcp.example.com/sse"}


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


# Tool credentials


async def test_credential_tool_is_refused_before_anything_is_stored(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        cases = [
            ({**MCP, "authorization": SENTINEL}, "tools[0].authorization"),
            ({**MCP, "headers": {"Authorization": f"Bearer {SENTINEL}"}}, "tools[0].headers"),
            (
                {**MCP, "server_url": f"https://mcp.example.com/sse?token={SENTINEL}"},
                "tools[0].server_url",
            ),
            (
                {
                    "type": "mcp_server",
                    "name": "w",
                    "url": "https://m.example",
                    "headers": {"k": 1},
                },
                "tools[0].headers",
            ),
        ]
        for tool, path in cases:
            body = {**BASE, "tools": [{"type": "function", "name": "f"}, tool]}
            response = await client.post("/jobs", json=body, headers=AUTH)
            assert response.status_code == 422, response.text
            assert path.replace("tools[0]", "tools[1]") in response.json()["detail"]
            assert SENTINEL not in response.text
        listed = (await client.get("/jobs", headers=AUTH)).json()
        assert listed["jobs"] == []


async def test_function_schema_with_credential_names_is_accepted(make_settings, clock):
    tool = {
        "type": "function",
        "name": "login",
        "parameters": {
            "type": "object",
            "properties": {"token": {"type": "string"}, "password": {"type": "string"}},
        },
    }
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        response = await client.post("/jobs", json={**BASE, "tools": [tool, MCP]}, headers=AUTH)
        assert response.status_code == 202, response.text
        view = (await client.get(f"/jobs/{response.json()['id']}", headers=AUTH)).json()
        assert view["tools"] == [tool, MCP]


async def test_job_detail_redacts_rows_stored_by_older_versions(make_settings, clock):
    stored_tools = [
        {
            **MCP,
            "authorization": SENTINEL,
            "headers": {"X-Api-Key": SENTINEL},
            "server_url": f"https://mcp.example.com/sse?api_key={SENTINEL}",
        }
    ]
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        app.state.store.insert_job(
            Job(
                id="job_v12",
                provider="fake",
                model="fake-ok",
                tier="soonest",
                state=JobState.COMPLETED,
                created_at=clock(),
                updated_at=clock(),
                deadline=None,
                worst_case_finish=clock(),
                turns_expected=1,
                max_output_tokens=1,
                instructions=None,
                webhook_url=None,
                metadata={},
                decision_reason="test",
                estimate={},
                continuation_id=None,
                last_error=None,
                tools=stored_tools,
            )
        )
        response = await client.get("/jobs/job_v12", headers=AUTH)
        assert response.status_code == 200
        assert SENTINEL not in response.text
        [tool] = response.json()["tools"]
        assert "authorization" not in tool and "headers" not in tool
        assert tool["server_url"] == "https://mcp.example.com/sse?api_key=REDACTED"
        assert tool["server_label"] == "wiki"
        # Only the view is redacted: the stored row is not changed.
        assert app.state.store.get_job("job_v12").tools == stored_tools


# Methods on public paths, body read time


def guard_app(**env):
    from deferred_broker.config import Settings

    settings = Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})
    calls: list[str] = []

    async def app(scope, receive, send):
        calls.append(scope["path"])
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    return RequestGuard(app, settings), calls


def endless_receive():
    """One chunk, then nothing: a client that never finishes its body."""
    reads = 0

    async def receive():
        nonlocal reads
        reads += 1
        if reads == 1:
            return {"type": "http.request", "body": b"x", "more_body": True}
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    def count() -> int:
        return reads

    return receive, count


async def call(guard, method, path, headers=()):
    receive, reads = endless_receive()
    sent: list[dict] = []

    async def send(message):
        sent.append(message)

    scope = {"type": "http", "method": method, "path": path, "headers": list(headers)}
    await asyncio.wait_for(guard(scope, receive, send), timeout=5)
    start = next(m for m in sent if m["type"] == "http.response.start")
    return start["status"], dict(start["headers"]), reads()


async def test_health_get_never_reads_the_body():
    guard, calls = guard_app()
    status, _, reads = await call(guard, "GET", "/health")
    assert (status, reads, calls) == (200, 0, ["/health"])


async def test_other_methods_on_public_paths_are_refused_before_any_read():
    guard, calls = guard_app()
    for method, path, allow in [
        ("POST", "/health", b"GET, HEAD"),
        ("PUT", "/health", b"GET, HEAD"),
        ("GET", "/webhooks/openai", b"POST"),
        ("PUT", "/webhooks/openai", b"POST"),
    ]:
        status, headers, reads = await call(guard, method, path)
        assert (status, headers[b"allow"], reads) == (405, allow, 0), (method, path)
    assert calls == []


async def test_a_body_that_never_completes_gets_408():
    guard, calls = guard_app(BROKER_BODY_READ_TIMEOUT_SECONDS="0.05")
    auth = [(b"authorization", f"Bearer {TOKEN}".encode())]
    status, _, _ = await call(guard, "POST", "/jobs", auth)
    assert status == 408
    status, _, _ = await call(guard, "POST", "/webhooks/openai")
    assert status == 408
    assert calls == []


async def test_public_methods_through_the_app(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        assert (await client.get("/health")).status_code == 200
        for method in ("POST", "DELETE"):
            response = await client.request(method, "/health", content=b"x" * 10)
            assert response.status_code == 405 and response.headers["allow"] == "GET, HEAD"
        response = await client.get("/webhooks/openai")
        assert response.status_code == 405 and response.headers["allow"] == "POST"


# Submit-time DNS


async def test_slow_dns_at_submit_is_a_503_within_the_deadline(make_settings, clock):
    async def slow(host, port):
        await asyncio.sleep(3600)
        return []

    settings = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS, BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS="0.05"
    )
    async with running(settings, providers=fake(clock), clock=clock, resolver=slow) as (client, _):
        body = {**BASE, "webhook_url": "https://hooks.example.com/in"}
        response = await asyncio.wait_for(client.post("/jobs", json=body, headers=AUTH), 5)
        assert response.status_code == 503 and response.headers["retry-after"] == "5"
        assert "BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS" in response.text
        assert (await client.get("/jobs", headers=AUTH)).json()["jobs"] == []


async def test_dns_slots_full_is_a_503_with_retry_after(make_settings, clock):
    release = asyncio.Event()

    async def stuck(host, port):
        await release.wait()
        return ["93.184.216.34"]

    settings = make_settings(
        BROKER_WEBHOOK_ENDPOINTS=ENDPOINTS,
        BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS="0.05",
        BROKER_WEBHOOK_DNS_CONCURRENCY="1",
    )
    async with running(settings, providers=fake(clock), clock=clock, resolver=stuck) as (
        client,
        _,
    ):
        body = {**BASE, "webhook_url": "https://hooks.example.com/in"}
        first = await client.post("/jobs", json=body, headers=AUTH)
        assert first.status_code == 503  # its lookup is still running and holds the slot
        second = await client.post("/jobs", json=body, headers=AUTH)
        assert second.status_code == 503 and second.headers["retry-after"] == "5"
        assert "retry later" in second.json()["detail"]
        release.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        third = await client.post("/jobs", json=body, headers=AUTH)
        assert third.status_code == 202, third.text


# Host header


async def test_no_slash_redirect_with_a_foreign_host(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        headers = {**AUTH, "host": "evil.example"}
        response = await client.get("/jobs/", headers=headers)
        assert response.status_code == 404
        assert "location" not in response.headers
        assert (await client.get("/jobs", headers=headers)).status_code == 200


async def test_trusted_hosts_refuse_other_hosts(make_settings, clock):
    settings = make_settings(BROKER_TRUSTED_HOSTS="broker.example.com,*.internal.example")
    async with running(settings, providers=fake(clock), clock=clock) as (client, _):
        # GET and HEAD /health are exempt (the image healthcheck uses 127.0.0.1).
        assert (await client.get("/health", headers={"host": "evil.example"})).status_code == 200
        assert (
            await client.post("/webhooks/openai", headers={"host": "evil.example"})
        ).status_code == 400
        assert (
            await client.get("/jobs", headers={**AUTH, "host": "evil.example"})
        ).status_code == 400
        for host in ("broker.example.com", "broker.example.com:8000", "a.internal.example"):
            assert (await client.get("/health", headers={"host": host})).status_code == 200, host


async def test_without_trusted_hosts_every_host_is_served(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        for host in ("broker", "evil.example", "10.0.0.5:8000"):
            assert (await client.get("/health", headers={"host": host})).status_code == 200
