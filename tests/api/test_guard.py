"""Auth and body limits are enforced before the body is read (RequestGuard)."""

import asyncio

from conftest import AUTH, TOKEN, running

from deferred_broker.app import create_app

CHUNK = b"x" * (64 * 1024)
MIB = 1024 * 1024


async def probe(
    app, path: str, headers: list[tuple[bytes, bytes]], total: int
) -> tuple[int | None, int]:
    """Send ``total`` bytes in chunks straight to the ASGI app.

    Returns the response status and how many body bytes the app pulled before it answered.
    """
    consumed = 0
    chunks = total // len(CHUNK)
    sent = 0
    status: int | None = None

    async def receive():
        nonlocal consumed, sent
        if sent < chunks:
            sent += 1
            consumed += len(CHUNK)
            return {"type": "http.request", "body": CHUNK, "more_body": sent < chunks}
        return {"type": "http.disconnect"}

    async def send(message):
        nonlocal status
        if message["type"] == "http.response.start" and status is None:
            status = message["status"]

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", b"application/json"), *headers],
        "client": ("192.0.2.10", 1234),
        "server": ("broker", 80),
    }
    await asyncio.wait_for(app(scope, receive, send), timeout=10)
    return status, consumed


def bearer(token: str = TOKEN) -> list[tuple[bytes, bytes]]:
    return [(b"authorization", f"Bearer {token}".encode())]


async def guarded_app(make_settings, **env):
    settings = make_settings(OPENAI_WEBHOOK_SECRET="whsec_" + "QUJD" * 8, **env)
    return create_app(settings, background=False, configure_logging=False)


async def test_unauthenticated_body_is_never_read(make_settings):
    app = await guarded_app(make_settings)
    async with app.router.lifespan_context(app):
        assert await probe(app, "/jobs", [], 8 * MIB) == (401, 0)
        assert await probe(app, "/jobs/x/continue", bearer("nope"), 8 * MIB) == (401, 0)
        assert await probe(app, "/jobs/x/cancel", [], MIB) == (401, 0)


async def test_invalid_json_without_token_gets_401_not_422(make_settings, clock):
    async with running(make_settings(), clock=clock) as (client, _):
        headers = {"content-type": "application/json"}
        response = await client.post("/jobs", content=b"not json", headers=headers)
        assert response.status_code == 401
        assert response.headers["www-authenticate"] == "Bearer"
        assert response.json() == {"detail": "missing or invalid bearer token"}


async def test_declared_length_over_limit_rejected_before_reading(make_settings):
    app = await guarded_app(make_settings)
    async with app.router.lifespan_context(app):
        length = [(b"content-length", str(10 * MIB).encode())]
        assert await probe(app, "/jobs", bearer() + length, 10 * MIB) == (413, 0)
        hook = [(b"content-length", str(100 * 1024).encode())]
        assert await probe(app, "/webhooks/openai", hook, 128 * 1024) == (413, 0)


async def test_chunked_body_stops_at_the_limit(make_settings):
    app = await guarded_app(make_settings)
    async with app.router.lifespan_context(app):
        status, consumed = await probe(app, "/jobs", bearer(), 8 * MIB)
        assert status == 413
        assert consumed <= MIB + len(CHUNK)
        status, consumed = await probe(app, "/webhooks/openai", [], 8 * MIB)
        assert status == 413
        assert consumed <= 64 * 1024 + len(CHUNK)


async def test_body_limit_is_configurable(make_settings, clock):
    settings = make_settings(BROKER_MAX_BODY_BYTES="2048")
    async with running(settings, clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-ok", "input": "x" * 3000, "tier": "2h"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 413
        small = {**body, "input": "hello"}
        assert (await client.post("/jobs", json=small, headers=AUTH)).status_code == 202


async def test_public_routes_stay_open(make_settings, clock):
    async with running(make_settings(), clock=clock) as (client, _):
        assert (await client.get("/health")).status_code == 200
        # Without OPENAI_WEBHOOK_SECRET the receiver answers 404, not 401.
        assert (await client.post("/webhooks/openai", content=b"{}")).status_code == 404
