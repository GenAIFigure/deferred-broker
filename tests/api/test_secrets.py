"""A full job with sentinel secrets: none of them may leak anywhere."""

import base64
import json
import logging
from pathlib import Path

import httpx
import respx
from conftest import AUTH, TOKEN, fixture, running

from deferred_broker.logging import JsonFormatter
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.webhooks import sign

BASE = "https://openai.test/v1"
KEY = "sk-SENTINEL-openai-key-0123456789"
INBOUND = "whsec_" + base64.b64encode(b"SENTINEL-inbound-secret").decode()
OUTBOUND = "whsec_" + base64.b64encode(b"SENTINEL-outbound-secret").decode()
SENTINELS = [KEY, INBOUND, OUTBOUND, "SENTINEL-outbound-secret", "SENTINEL-inbound-secret"]
RID = fixture("openai/get_completed.json")["id"]


async def test_no_secret_in_logs_responses_or_database(make_settings, clock, tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    db_path = tmp_path / "leak.db"
    settings = make_settings(
        BROKER_DB_PATH=str(db_path),
        OPENAI_API_KEY=KEY,
        OPENAI_WEBHOOK_SECRET=INBOUND,
        BROKER_WEBHOOK_ENDPOINTS=json.dumps({"https://hooks.example.com": OUTBOUND}),
    )
    assert settings.openai_api_key is not None
    hook_requests: list[httpx.Request] = []

    def hook(request: httpx.Request) -> httpx.Response:
        hook_requests.append(request)
        return httpx.Response(200)

    bodies: list[str] = []
    echo = {"error": {"code": "invalid_api_key", "message": f"Incorrect API key provided: {KEY}"}}
    with respx.mock(assert_all_called=False) as mock:
        create = mock.post(f"{BASE}/responses")
        create.side_effect = [
            httpx.Response(401, json=echo),
            httpx.Response(200, json=fixture("openai/derived_create_queued.json")),
        ]
        fetch = mock.get(f"{BASE}/responses/{RID}")
        fetch.side_effect = [
            httpx.Response(500, json={"error": {"message": f"upstream said {KEY}"}}),
            httpx.Response(200, json=fixture("openai/get_completed.json")),
        ]
        provider = OpenAIProvider(settings.openai_api_key, base_url=BASE)
        async with running(
            settings,
            providers={"openai": provider},
            clock=clock,
            webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(hook)),
        ) as (client, app):
            body = {
                "provider": "openai",
                "model": "gpt-6.2-astra",
                "input": "hi",
                "tier": "2h",
                "webhook_url": "https://hooks.example.com/in",
            }
            rejected = await client.post("/jobs", json=body, headers=AUTH)
            assert rejected.status_code == 502
            bodies.append(rejected.text)
            accepted = await client.post("/jobs", json=body, headers=AUTH)
            assert accepted.status_code == 202
            bodies.append(accepted.text)
            job_id = accepted.json()["id"]

            raw = json.dumps(
                fixture("openai/webhook_response_completed.json") | {"data": {"id": RID}}
            )
            ts = int(clock())
            headers = {
                "webhook-id": "wh_1",
                "webhook-timestamp": str(ts),
                "webhook-signature": sign(INBOUND, "wh_1", ts, raw.encode()),
            }
            inbound = await client.post("/webhooks/openai", content=raw, headers=headers)
            bodies.append(inbound.text)
            await app.state.poller.run_once()  # vendor 500 with the key in its body
            await app.state.poller.poke(app.state.store.latest_turn(job_id))
            await app.state.poller.run_once()  # completed
            await app.state.webhooks.run_once()
            for path in (f"/jobs/{job_id}", "/savings", "/health"):
                response = await client.get(path, headers=AUTH)
                assert response.status_code == 200
                bodies.append(response.text)
            assert json.loads(bodies[-3])["state"] == "completed"

        sent = [c.request for c in create.calls] + [c.request for c in fetch.calls]
        assert all(r.headers["authorization"] == f"Bearer {KEY}" for r in sent)

    # job.failed for the refused submit (its error text came from the vendor's echo of
    # the key), then job.completed.
    assert [json.loads(r.content)["type"] for r in hook_requests] == ["job.failed", "job.completed"]
    wire = "".join(r.content.decode() + json.dumps(dict(r.headers)) for r in hook_requests)

    formatter = JsonFormatter()
    logs = "\n".join(formatter.format(r) for r in caplog.records)
    logs += "\n".join(r.getMessage() for r in caplog.records)
    assert "fetch failed" in logs  # the vendor error path was exercised and logged

    database = b"".join(
        Path(str(db_path) + suffix).read_bytes()
        for suffix in ("", "-wal", "-shm")
        if Path(str(db_path) + suffix).exists()
    )
    for secret in [*SENTINELS, TOKEN]:
        for body_text in bodies:
            assert secret not in body_text
        assert secret not in logs
        assert secret not in wire
        assert secret.encode() not in database
