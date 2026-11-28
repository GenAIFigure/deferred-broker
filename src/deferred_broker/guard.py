"""ASGI middleware that checks auth and body size before any body is read.

FastAPI reads and parses the whole request body before it runs route
dependencies, so a bearer check in a dependency comes too late to stop an
unauthenticated client from making the broker buffer a large body. This
middleware runs first:

1. Every path except ``/health`` and ``/webhooks/openai`` needs the bearer
   token. A missing or wrong token gets ``401`` from the headers alone.
2. A ``Content-Length`` above the limit gets ``413`` without reading.
3. The body is read in chunks up to the limit (this also covers chunked
   bodies without ``Content-Length``) and gets ``413`` as soon as it is
   larger. A body within the limit is replayed to the app unchanged.

The limit is ``BROKER_MAX_BODY_BYTES`` for the API and 64 KiB for
``/webhooks/openai``, whose signature is checked by the route itself.
"""

from __future__ import annotations

import json
from typing import Any

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from deferred_broker.auth import UNAUTHORIZED_DETAIL, token_ok
from deferred_broker.config import Settings

PUBLIC_PATHS = frozenset({"/health"})
WEBHOOK_PATH = "/webhooks/openai"
WEBHOOK_MAX_BODY_BYTES = 64 * 1024


class RequestGuard:
    def __init__(self, app: ASGIApp, settings: Settings) -> None:
        self.app = app
        self._token = settings.api_token.get_secret_value()
        self._max_body = settings.max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path: str = scope["path"]
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
        webhook = path == WEBHOOK_PATH
        protected = path not in PUBLIC_PATHS and not webhook
        if protected and not token_ok(headers.get("authorization", ""), self._token):
            await _reply(send, 401, UNAUTHORIZED_DETAIL, [(b"www-authenticate", b"Bearer")])
            return
        limit = WEBHOOK_MAX_BODY_BYTES if webhook else self._max_body
        declared = headers.get("content-length")
        if declared is not None:
            try:
                too_large = int(declared) > limit
            except ValueError:
                await _reply(send, 400, "invalid content-length")
                return
            if too_large:
                await _reply(send, 413, "payload too large")
                return

        body: list[bytes] = []
        size = 0
        while True:
            message = await receive()
            if message["type"] != "http.request":
                return  # client disconnected before the body was complete
            chunk = message.get("body", b"")
            size += len(chunk)
            if size > limit:
                await _reply(send, 413, "payload too large")
                return
            body.append(chunk)
            if not message.get("more_body", False):
                break

        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": b"".join(body), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


async def _reply(
    send: Send, status: int, detail: str, extra: list[tuple[bytes, bytes]] | None = None
) -> None:
    payload: dict[str, Any] = {"detail": detail}
    content = json.dumps(payload).encode()
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(content)).encode()),
        *(extra or []),
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": content})
