"""HTTP helpers shared by the vendor adapters.

Create calls are retried only when the request cannot have reached the
vendor (connect errors, pool timeouts) or the vendor refused it with 429.
A timeout or broken connection after the request was sent is never retried,
because a second create could start a second billed job. Reads (fetch) are
not retried here; the poller tries again on its next schedule.

Answers are streamed and read up to a byte limit (BROKER_VENDOR_MAX_RESPONSE_BYTES,
counted after content decoding), so one large answer cannot take the process's
memory. The body is parsed on the event loop: the limit bounds the parse time too
(about 1 ms per MiB), and a worker thread would not shorten the stall, because the
JSON parser holds the GIL for the whole parse.
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any

import httpx

from deferred_broker.logging import sanitise
from deferred_broker.providers.base import ProviderError

CREATE_ATTEMPTS = 3
CREATE_BACKOFF_SECONDS = 1.0
DEFAULT_TIMEOUT = httpx.Timeout(60.0, connect=10.0)
DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024
LIMIT_NAME = "BROKER_VENDOR_MAX_RESPONSE_BYTES"
# An error answer is read only for its code and message.
ERROR_BODY_BYTES = 64 * 1024
# The start of an oversized create answer is kept to look for the vendor id.
HEAD_BYTES = 4096
# Only an id that is the first member of the top-level object counts, so a nested
# "id" can never be taken for the turn's.
_LEADING_ID = re.compile(rb'\A\s*\{\s*"id"\s*:\s*"([A-Za-z0-9_.:-]{1,256})"')


class _TooLarge(Exception):
    def __init__(self, size: int, head: bytes) -> None:
        super().__init__(size)
        self.size = size
        self.head = head


async def _read_capped(response: httpx.Response, limit: int) -> bytes:
    """The decoded body, or ``_TooLarge`` as soon as it passes ``limit`` bytes."""
    declared = response.headers.get("content-length", "").strip()
    encoding = response.headers.get("content-encoding", "identity").strip().lower()
    # Without content coding the declared length is the decoded length: refuse after
    # reading only the head.
    declared_over = encoding in ("", "identity") and declared.isdigit() and int(declared) > limit
    chunks: list[bytes] = []
    size = 0
    async for chunk in response.aiter_bytes():
        chunks.append(chunk)
        size += len(chunk)
        if size > limit or (declared_over and size >= HEAD_BYTES):
            break
    if size > limit or declared_over:
        seen = max(size, int(declared) if declared_over else 0)
        raise _TooLarge(seen, b"".join(chunks)[:HEAD_BYTES])
    return b"".join(chunks)


def _too_large(action: str, exc: _TooLarge, limit: int, *, created: bool) -> ProviderError:
    text = (
        f"{action} answer is larger than {LIMIT_NAME} (limit {limit} bytes, answer at least "
        f"{exc.size} bytes)"
    )
    if not created:
        return ProviderError(
            f"{text}; the turn is kept and read again once the limit is raised",
            oversized=True,
        )
    match = _LEADING_ID.match(exc.head)
    if match is not None:
        # handle_from_create's contract: the vendor accepted the turn and its id is
        # known, so the caller stores the id and retrieves the status later.
        vendor_id = match.group(1).decode()
        return ProviderError(
            f"create answer for vendor id {vendor_id} could not be read: {text}; the vendor "
            "accepted the turn, its status is unknown",
            outcome_unknown=True,
            vendor_id=vendor_id,
            oversized=True,
        )
    return ProviderError(
        f"{text}; outcome unknown, check the vendor console",
        outcome_unknown=True,
        oversized=True,
    )


def vendor_error(status_code: int, raw: bytes | None, action: str) -> ProviderError:
    message = f"HTTP {status_code}"
    try:
        body = json.loads(raw) if raw else None
    except ValueError:
        body = None
    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict):
            code = err.get("code") or err.get("status") or err.get("type")
            text = err.get("message")
            parts = [str(p) for p in (code, text) if p]
            if parts:
                message = f"HTTP {status_code}: " + ": ".join(parts)
    return ProviderError(sanitise(f"{action} failed, {message}") or action, status_code=status_code)


async def _read_answer(
    response: httpx.Response, limit: int, action: str, *, created: bool
) -> bytes:
    """The body of a 2xx answer within ``limit``; a vendor error otherwise."""
    if response.status_code >= 400:
        try:
            raw: bytes | None = await _read_capped(response, ERROR_BODY_BYTES)
        except _TooLarge:
            raw = None
        raise vendor_error(response.status_code, raw, action)
    try:
        return await _read_capped(response, limit)
    except _TooLarge as exc:
        raise _too_large(action, exc, limit, created=created) from None


def json_body(raw: bytes, action: str, *, created: bool = False) -> dict[str, Any]:
    """Parse a vendor answer. ``created``: a 2xx to a create may mean a started job."""
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        # RecursionError: nesting deeper than the parser's recursion limit.
        raise ProviderError(
            f"{action} failed, response is not JSON"
            + ("; outcome unknown, check the vendor console" if created else ""),
            outcome_unknown=created,
        ) from exc
    if not isinstance(data, dict):
        raise ProviderError(
            f"{action} failed, unexpected response shape"
            + ("; outcome unknown, check the vendor console" if created else ""),
            outcome_unknown=created,
        )
    return data


async def create(
    client: httpx.AsyncClient,
    url: str,
    body: dict[str, Any],
    headers: dict[str, str],
    *,
    max_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
) -> dict[str, Any]:
    for attempt in range(1, CREATE_ATTEMPTS + 1):
        last = attempt == CREATE_ATTEMPTS
        try:
            async with client.stream("POST", url, json=body, headers=headers) as response:
                if response.status_code == 429 and not last:
                    raw = None
                else:
                    raw = await _read_answer(response, max_bytes, "create", created=True)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            if last:
                raise ProviderError(
                    sanitise(f"create failed, could not connect: {exc}") or ""
                ) from exc
            await asyncio.sleep(CREATE_BACKOFF_SECONDS * attempt)
            continue
        except httpx.TransportError as exc:
            # Also a read that breaks off after the answer started: the vendor has it.
            raise ProviderError(
                "create outcome unknown (the request may have reached the vendor); "
                "not retried to avoid a duplicate billed job",
                outcome_unknown=True,
            ) from exc
        if raw is None:
            await asyncio.sleep(CREATE_BACKOFF_SECONDS * attempt)
            continue
        return json_body(raw, "create", created=True)
    raise AssertionError("unreachable")


async def get(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    action: str = "fetch",
    *,
    max_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
) -> dict[str, Any]:
    try:
        async with client.stream("GET", url, headers=headers) as response:
            raw = await _read_answer(response, max_bytes, action, created=False)
    except httpx.HTTPError as exc:
        raise ProviderError(sanitise(f"{action} failed: {type(exc).__name__}") or action) from exc
    return json_body(raw, action)


async def post(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    action: str,
    body: dict[str, Any] | None = None,
    *,
    max_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
) -> dict[str, Any]:
    try:
        async with client.stream("POST", url, headers=headers, json=body) as response:
            raw = await _read_answer(response, max_bytes, action, created=False)
    except httpx.HTTPError as exc:
        raise ProviderError(sanitise(f"{action} failed: {type(exc).__name__}") or action) from exc
    return json_body(raw, action)


def new_client(timeout: httpx.Timeout = DEFAULT_TIMEOUT) -> httpx.AsyncClient:
    # Vendor calls honour HTTPS_PROXY and custom CA settings from the environment.
    return httpx.AsyncClient(timeout=timeout, follow_redirects=False)
