"""ASGI middleware that checks auth and body size before any body is read.

FastAPI reads and parses the whole request body before it runs route
dependencies, so a bearer check in a dependency comes too late to stop an
unauthenticated client from making the broker buffer a large body. This
middleware runs first:

1. ``GET /health`` goes to the app at once, without reading any body, and
   ``HEAD /health`` gets the same status and headers without the body; any
   other method on ``/health`` gets ``405``. ``/webhooks/openai`` takes
   ``POST`` only, also answered with ``405`` before any read.
2. Every other path needs the bearer token. A missing or wrong token gets
   ``401`` from the headers alone.
3. A ``Content-Length`` above the limit gets ``413`` without reading.
4. The body is read in chunks up to the limit (this also covers chunked
   bodies without ``Content-Length``) and gets ``413`` as soon as it is
   larger, or ``408`` when it is not complete within
   ``BROKER_BODY_READ_TIMEOUT_SECONDS``. A body within the limits is
   replayed to the app unchanged.

The limit is ``BROKER_MAX_BODY_BYTES`` for the API and 64 KiB for
``/webhooks/openai``, whose signature is checked by the route itself.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from deferred_broker.auth import UNAUTHORIZED_DETAIL, token_ok
from deferred_broker.config import Settings

# Public paths and the methods each serves. HEAD is answered as GET without the body.
PUBLIC_PATHS = {"/health": ("GET", "HEAD")}
WEBHOOK_PATH = "/webhooks/openai"
WEBHOOK_METHOD = "POST"
WEBHOOK_MAX_BODY_BYTES = 64 * 1024


class RequestGuard:
    def __init__(self, app: ASGIApp, settings: Settings) -> None:
        self.app = app
        self._token = settings.api_token.get_secret_value()
        self._max_body = settings.max_body_bytes
        self._read_timeout = settings.body_read_timeout_seconds

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path: str = scope["path"]
        method: str = scope.get("method", "GET")
        public_methods = PUBLIC_PATHS.get(path)
        if public_methods is not None:
            if method not in public_methods:
                allow = ", ".join(public_methods).encode()
                await _reply(send, 405, "Method Not Allowed", [(b"allow", allow)])
                return
            # The route takes no body, so none is read: a client that keeps one open
            # cannot hold the request here.
            if method == "HEAD":
                # The route serves GET; HEAD gets its status and headers, no body.
                await self.app({**scope, "method": "GET"}, _no_body(receive), _headers_only(send))
                return
            await self.app(scope, _no_body(receive), send)
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
        webhook = path == WEBHOOK_PATH
        if webhook and method != WEBHOOK_METHOD:
            await _reply(send, 405, "Method Not Allowed", [(b"allow", WEBHOOK_METHOD.encode())])
            return
        protected = not webhook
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
        try:
            async with asyncio.timeout(self._read_timeout):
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
        except TimeoutError:
            # Buffered chunks are dropped with the request.
            await _reply(send, 408, "request body not received in time")
            return

        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": b"".join(body), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


def _no_body(receive: Receive) -> Receive:
    """A receive that reports an empty, complete body first, then defers to ``receive``."""
    sent = False

    async def empty() -> Message:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        return await receive()

    return empty


def _headers_only(send: Send) -> Send:
    """A send that passes the response start and drops the body, as HEAD requires."""

    async def wrapped(message: Message) -> None:
        if message["type"] == "http.response.body":
            if message.get("more_body", False):
                return
            message = {"type": "http.response.body", "body": b"", "more_body": False}
        await send(message)

    return wrapped


class TrustedHosts:
    """Starlette's Host allowlist, except for ``GET`` and ``HEAD /health``.

    The image healthcheck calls ``http://127.0.0.1:8080/health``, a Host an operator
    rarely lists in ``BROKER_TRUSTED_HOSTS``; refusing it would mark a working
    container unhealthy. ``/health`` is public and returns counts only, and no response
    of it is built from the Host header, so it needs no Host check.
    """

    def __init__(self, app: ASGIApp, allowed_hosts: list[str]) -> None:
        self.app = app
        self._checked = TrustedHostMiddleware(app, allowed_hosts=allowed_hosts, www_redirect=False)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] == "http"
            and scope["path"] in PUBLIC_PATHS
            and scope.get("method", "GET") in PUBLIC_PATHS[scope["path"]]
        ):
            await self.app(scope, receive, send)
            return
        await self._checked(scope, receive, send)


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
