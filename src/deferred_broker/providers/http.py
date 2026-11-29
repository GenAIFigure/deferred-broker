"""HTTP helpers shared by the vendor adapters.

Create calls are retried only when the request cannot have reached the
vendor (connect errors, pool timeouts) or the vendor refused it with 429.
A timeout or broken connection after the request was sent is never retried,
because a second create could start a second billed job. Reads (fetch) are
not retried here; the poller tries again on its next schedule.

Answers are streamed and read up to a byte limit (BROKER_VENDOR_MAX_RESPONSE_BYTES,
counted after content decoding), so one large answer cannot take the process's
memory. The broker asks for gzip or deflate only and decodes the raw bytes itself,
each decompression step bounded by the bytes left under the limit, so a small
compressed answer that would expand to gigabytes never gets more than the limit
allocated. The body is parsed on the event loop: the limit bounds the parse time too
(about 1 ms per MiB), and a worker thread would not shorten the stall, because the
JSON parser holds the GIL for the whole parse.
"""

from __future__ import annotations

import asyncio
import json
import re
import zlib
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
# The start of an oversized create answer is kept to look for the vendor id. It is no
# larger than the smallest allowed limit (64 KiB), so it never asks for more reading.
HEAD_BYTES = 64 * 1024
# The only content codings the broker accepts, sent as Accept-Encoding on every call.
# brotli and zstd are not asked for: the broker has no bounded decoder for them.
ACCEPT_ENCODING = "gzip, deflate"
_GZIP = ("gzip", "x-gzip")
# Compressed input is handed to zlib in steps of this size.
_INPUT_STEP = 64 * 1024
# A vendor id goes into fetch and cancel URLs, so only plain id characters count.
_VENDOR_ID = re.compile(r"[A-Za-z0-9_.:-]{1,256}")
# Tokens for top_level_id: whitespace, a complete JSON string (escapes included), a
# complete scalar, and the next character that matters inside a nested value.
_WS = re.compile(rb"[ \t\r\n]*")
_STRING = re.compile(rb'"(?:[^"\\\x00-\x1f]|\\.)*"', re.DOTALL)
_SCALAR = re.compile(rb"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|true|false|null")
_NESTED = re.compile(rb'["{}\[\]]')
_CLOSER = {ord("{"): ord("}"), ord("["): ord("]")}


def _ws(data: bytes, pos: int) -> int:
    found = _WS.match(data, pos)
    return found.end() if found is not None else pos


def top_level_id(prefix: bytes) -> str | None:
    """The string ``id`` member of the top-level JSON object in ``prefix``, if complete.

    ``prefix`` is the start of a JSON answer that was cut off. The top-level members
    are walked in order: a nested object or array is skipped with an explicit stack
    (no recursion) and a string with its escapes, so an ``id`` key inside a nested
    value or inside a string is never taken. Only the first ``HEAD_BYTES`` are read.
    None when the prefix ends before a top-level ``id`` string is complete, when that
    value is not a string of plain id characters, or when the prefix is not the start
    of a JSON object.
    """
    data = prefix[:HEAD_BYTES]
    end = len(data)
    pos = _ws(data, 0)
    if pos >= end or data[pos] != ord("{"):
        return None
    pos += 1
    while True:
        pos = _ws(data, pos)
        key_token = _STRING.match(data, pos)
        if key_token is None:
            return None  # the end of the object or of the prefix, or not JSON
        pos = _ws(data, key_token.end())
        if pos >= end or data[pos] != ord(":"):
            return None
        pos = _ws(data, pos + 1)
        if pos >= end:
            return None
        try:
            key = json.loads(key_token.group())
        except ValueError:
            return None
        if key == "id":
            value = _STRING.match(data, pos)
            if value is None:
                return None  # not a string, or cut off inside it
            try:
                vendor_id = json.loads(value.group())
            except ValueError:
                return None
            if isinstance(vendor_id, str) and _VENDOR_ID.fullmatch(vendor_id):
                return vendor_id
            return None
        skipped = _skip_value(data, pos)
        if skipped is None:
            return None
        pos = _ws(data, skipped)
        if pos >= end or data[pos] != ord(","):
            return None
        pos += 1


def _skip_value(data: bytes, pos: int) -> int | None:
    """The position after the complete JSON value at ``pos``; None if cut off or invalid."""
    first = data[pos]
    if first == ord('"'):
        token = _STRING.match(data, pos)
        return token.end() if token is not None else None
    if first not in _CLOSER:
        scalar = _SCALAR.match(data, pos)
        return scalar.end() if scalar is not None else None
    closers = [_CLOSER[first]]
    pos += 1
    while closers:
        found = _NESTED.search(data, pos)
        if found is None:
            return None
        char = data[found.start()]
        if char == ord('"'):
            token = _STRING.match(data, found.start())
            if token is None:
                return None
            pos = token.end()
            continue
        pos = found.end()
        if char in _CLOSER:
            closers.append(_CLOSER[char])
        elif char == closers[-1]:
            closers.pop()
        else:
            return None  # a closer that does not match its opener
    return pos


class _TooLarge(Exception):
    def __init__(self, size: int, head: bytes) -> None:
        super().__init__(size)
        self.size = size
        self.head = head


class _Undecodable(Exception):
    """The answer's content coding is not accepted, or its compressed data is corrupt."""


class _Inflater:
    """gzip or deflate decoding that never returns more than the budget it is given."""

    def __init__(self, coding: str) -> None:
        gzip = coding in _GZIP
        # deflate should be zlib-wrapped, but some servers send raw deflate: try the
        # wrapper first and fall back on the first chunk, as httpx does.
        self._fallback = not gzip
        self._z = zlib.decompressobj(zlib.MAX_WBITS | 16 if gzip else zlib.MAX_WBITS)

    def decode(self, data: bytes | memoryview, budget: int) -> bytes:
        """At most ``budget`` bytes decoded from ``data``; the rest is in ``pending``."""
        try:
            out = self._z.decompress(data, budget)
        except zlib.error as exc:
            if not self._fallback:
                raise _Undecodable(f"compressed answer is corrupt ({exc})") from None
            self._fallback = False
            self._z = zlib.decompressobj(-zlib.MAX_WBITS)
            return self.decode(data, budget)
        self._fallback = False
        return out

    @property
    def pending(self) -> bytes:
        # Input the last call left undecoded because it reached its budget. Bytes after
        # the end of the compressed stream are ignored, as httpx does.
        return b"" if self._z.eof else self._z.unconsumed_tail


def _with_accept_encoding(headers: dict[str, str]) -> dict[str, str]:
    kept = {k: v for k, v in headers.items() if k.lower() != "accept-encoding"}
    return {**kept, "Accept-Encoding": ACCEPT_ENCODING}


async def _read_capped(response: httpx.Response, limit: int) -> bytes:
    """The decoded body, or ``_TooLarge`` as soon as it passes ``limit`` bytes.

    The raw bytes are decoded here, not by httpx, and no decompression step may return
    more than the bytes left under the limit plus one (to tell "over" from "exactly
    the limit"), so the memory held stays about twice the limit whatever the ratio.
    """
    declared = response.headers.get("content-length", "").strip()
    codings = [
        c.strip().lower()
        for c in response.headers.get("content-encoding", "").split(",")
        if c.strip().lower() not in ("", "identity")
    ]
    if len(codings) > 1 or (codings and codings[0] not in (*_GZIP, "deflate")):
        raise _Undecodable(
            f"answer uses content coding {', '.join(codings)!r}; the broker accepts "
            f"{ACCEPT_ENCODING} only"
        )
    if response.is_stream_consumed:
        # The body is in memory already (a response built from bytes, as a mock
        # transport returns it); only the limit is left to apply.
        body = response.content
        if len(body) > limit:
            raise _TooLarge(len(body), body[:HEAD_BYTES])
        return body
    inflater = _Inflater(codings[0]) if codings else None
    # Without content coding the declared length is the decoded length: refuse after
    # reading only the head.
    declared_over = inflater is None and declared.isdigit() and int(declared) > limit
    chunks: list[bytes] = []
    size = 0
    async for raw in response.aiter_raw():
        if inflater is None:
            chunks.append(raw)
            size += len(raw)
        else:
            # Fed in steps, so the undecoded rest zlib copies out stays small too.
            view = memoryview(raw)
            for start in range(0, len(view), _INPUT_STEP):
                pending: bytes | memoryview = view[start : start + _INPUT_STEP]
                while pending and size <= limit:
                    part = inflater.decode(pending, limit + 1 - size)
                    if not part and inflater.pending:
                        raise _Undecodable("compressed answer made no progress")
                    pending = inflater.pending
                    chunks.append(part)
                    size += len(part)
                if size > limit:
                    break
        if size > limit or (declared_over and size >= HEAD_BYTES):
            break
    if size > limit or declared_over:
        seen = max(size, int(declared) if declared_over else 0)
        raise _TooLarge(seen, _head(chunks))
    return b"".join(chunks)


def _head(chunks: list[bytes]) -> bytes:
    head = bytearray()
    for chunk in chunks:
        head += chunk[: HEAD_BYTES - len(head)]
        if len(head) >= HEAD_BYTES:
            break
    return bytes(head)


def _too_large(action: str, exc: _TooLarge, limit: int, *, created: bool) -> ProviderError:
    text = (
        f"{action} answer is larger than {LIMIT_NAME} (limit {limit} bytes, answer at least "
        f"{exc.size} bytes)"
    )
    if not created:
        return ProviderError(
            f"{text}; the turn is kept and read again once the limit is raised",
            oversized=True,
            response_limit=limit,
        )
    vendor_id = top_level_id(exc.head)
    if vendor_id is not None:
        # handle_from_create's contract: the vendor accepted the turn and its id is
        # known, so the caller stores the id and retrieves the status later.
        return ProviderError(
            f"create answer for vendor id {vendor_id} could not be read: {text}; the vendor "
            "accepted the turn, its status is unknown",
            outcome_unknown=True,
            vendor_id=vendor_id,
            oversized=True,
            response_limit=limit,
        )
    return ProviderError(
        f"{text}; outcome unknown, check the vendor console",
        outcome_unknown=True,
        oversized=True,
        response_limit=limit,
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
        except (_TooLarge, _Undecodable):
            raw = None
        raise vendor_error(response.status_code, raw, action)
    try:
        return await _read_capped(response, limit)
    except _TooLarge as exc:
        raise _too_large(action, exc, limit, created=created) from None
    except _Undecodable as exc:
        unknown = "; outcome unknown, check the vendor console" if created else ""
        raise ProviderError(
            sanitise(f"{action} failed, {exc}{unknown}") or action, outcome_unknown=created
        ) from None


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
            async with client.stream(
                "POST", url, json=body, headers=_with_accept_encoding(headers)
            ) as response:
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
        async with client.stream("GET", url, headers=_with_accept_encoding(headers)) as response:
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
        async with client.stream(
            "POST", url, headers=_with_accept_encoding(headers), json=body
        ) as response:
            raw = await _read_answer(response, max_bytes, action, created=False)
    except httpx.HTTPError as exc:
        raise ProviderError(sanitise(f"{action} failed: {type(exc).__name__}") or action) from exc
    return json_body(raw, action)


def new_client(timeout: httpx.Timeout = DEFAULT_TIMEOUT) -> httpx.AsyncClient:
    # Vendor calls honour HTTPS_PROXY and custom CA settings from the environment.
    return httpx.AsyncClient(timeout=timeout, follow_redirects=False)
