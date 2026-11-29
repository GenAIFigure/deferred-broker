"""HTTP helpers shared by the vendor adapters.

Create calls are retried only when the request cannot have reached the
vendor (``_UNSENT``: no pool slot, no connection, a proxy that refused the tunnel)
or the vendor refused it with 429. Such a call is ``not_sent`` when no attempt
reached the vendor. A timeout or broken connection after the request was sent is
never retried, because a second create could start a second billed job. Reads
(fetch) are not retried here; the poller tries again on its next schedule.

Only a 2xx is a vendor answer. Any other status is final as soon as its headers
arrive: its diagnostic body is read within ERROR_BODY_BYTES and ``_ERROR_DEPTH``
nesting levels, and a body that cannot be read only leaves out the vendor's text.
A 2xx create answer that cannot be read to its end (too large, a broken compressed
stream, a broken connection, invalid JSON) still names the turn when its decoded
start holds a complete top-level id; that id is kept so the turn is polled.

Answers are streamed and read up to a byte limit (BROKER_VENDOR_MAX_RESPONSE_BYTES,
counted after content decoding), so one large answer cannot take the process's
memory. The broker asks for gzip or deflate only and decodes the raw bytes itself,
each decompression step bounded by the bytes left under the limit, so a small
compressed answer that would expand to gigabytes never gets more than the limit
allocated. The raw bytes of a compressed answer have a budget of their own
(``raw_budget``), so input that decodes to nothing cannot keep the read going, and a
compressed answer counts only when its compressed stream is complete. The body is
parsed on the event loop: the limit bounds the parse time too (about 1 ms per MiB),
and a worker thread would not shorten the stall, because the JSON parser holds the GIL
for the whole parse.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import itertools
import json
import re
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import httpx

from deferred_broker.logging import sanitise
from deferred_broker.providers.base import ProviderError

CREATE_ATTEMPTS = 3
CREATE_BACKOFF_SECONDS = 1.0
# The pool wait is short: a create attempt that gets no connection slot never reached
# the vendor, and three such attempts must end (as not sent) well inside the create
# limit (api.CREATE_CALL_LIMIT_SECONDS, 150 s): per attempt at most the pool wait plus
# the TCP connect and the TLS handshake (10 s each), so 3 x 30 s plus 3 s of backoff.
# A slot that stays busy for 10 s means more than 100 calls to one vendor are open
# (httpx's default limit); failing fast as not sent is the better answer then.
DEFAULT_TIMEOUT = httpx.Timeout(60.0, connect=10.0, pool=10.0)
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
_GZIP_WBITS = zlib.MAX_WBITS | 16
_ZLIB_WBITS = zlib.MAX_WBITS
_RAW_DEFLATE_WBITS = -zlib.MAX_WBITS
# A zlib header is two bytes: zlib accepts or refuses it once it has both.
_ZLIB_HEADER_BYTES = 2
# Compressed input is handed to zlib in steps of this size.
_INPUT_STEP = 64 * 1024
# gzip members one answer may have. RFC 1952 allows a series of members, and a server
# that compresses per write may send a few; both vendors send one. Each member costs a
# new zlib decoder, so without a cap a body of empty 20-byte members up to the raw budget
# (about 950,000 at the default limit) keeps the event loop busy for over a second.
MAX_GZIP_MEMBERS = 16
# Fixed part of the raw budget: gzip and zlib framing (18 and 6 bytes), optional gzip
# header fields (FEXTRA alone may be 65537 bytes) and flush markers.
_RAW_OVERHEAD = 128 * 1024
# Failures raised before the request was written, so the vendor cannot have seen it:
# no connection pool slot (PoolTimeout); no TCP or TLS connection to the vendor or the
# proxy (ConnectError, ConnectTimeout: httpcore raises them only while connecting, never
# for a read or write on an open connection); and a proxy that refused the CONNECT
# tunnel or the SOCKS handshake (ProxyError), before any byte for the vendor was sent.
# Write, read and protocol errors are not here: the request may have been sent.
_UNSENT = (httpx.PoolTimeout, httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError)
# A diagnostic (non-2xx) body nested deeper than this is not parsed; vendor error
# bodies are a few levels deep.
_ERROR_DEPTH = 32
# A 2xx answer nested deeper than this is handled as not JSON. Checked before parsing,
# because parsers differ by Python version: 3.12 and 3.13 raise RecursionError near
# 1000 levels, 3.14 parses far deeper. Answers nest about 6 to 8 levels (response,
# output item, content part, annotations); tool call arguments mirror tool schemas,
# which the broker caps at 64 levels (tool_policy), so 128 leaves room for both.
ANSWER_DEPTH = 128
# The depth check walks the body in blocks of this size, so it holds little beside it.
_DEPTH_BLOCK = 16 * 1024
_NOT_QUOTE_OR_BRACKET = bytes(b for b in range(256) if b not in b'"[]{}')
_BRACKET_STEP = bytes.maketrans(b"[{]}", b"\x01\x01\xff\xff")
# A vendor id goes into fetch and cancel URLs, so only plain id characters count.
_VENDOR_ID = re.compile(r"[A-Za-z0-9_.:-]{1,256}")
# Tokens for top_level_id: whitespace, a complete JSON string (escapes included), a
# complete scalar, and the next character that matters inside a nested value.
_WS = re.compile(rb"[ \t\r\n]*")
_STRING = re.compile(rb'"(?:[^"\\\x00-\x1f]|\\.)*"', re.DOTALL)
_SCALAR = re.compile(rb"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|true|false|null")
_NESTED = re.compile(rb'["{}\[\]]')
_CLOSER = {ord("{"): ord("}"), ord("["): ord("]")}


@dataclass
class CreateWatch:
    """What a create call learned before it ended, for a caller that is cancelled.

    ``vendor_id`` is set as soon as the decoded start of a 2xx create answer names the
    turn: when the read is cancelled (the request went away, the server is stopping, the
    caller's time limit ran out) and also once the whole body is read. A cancellation
    cannot be turned into an outcome here, so the caller reads this after it.
    """

    vendor_id: str | None = None
    # True while the create waits to send its next request: before the first one, while
    # the adapter gets its credentials (``nothing_sent_yet``), and between attempts, when
    # every attempt so far started nothing at the vendor (a 429, or never sent). A
    # cancellation there is a definite outcome. ``refused``: an attempt got the vendor's
    # 429.
    waiting_to_send: bool = False
    refused: bool = False


_WATCH: contextvars.ContextVar[CreateWatch | None] = contextvars.ContextVar(
    "create_watch", default=None
)


def _noted(vendor_id: str | None) -> None:
    watch = _WATCH.get()
    if watch is not None and vendor_id is not None:
        watch.vendor_id = vendor_id


async def _backoff(attempt: int, refused: bool) -> None:
    """Wait before the next create attempt; the attempts so far started nothing."""
    watch = _WATCH.get()
    if watch is not None:
        watch.waiting_to_send, watch.refused = True, refused
    await asyncio.sleep(CREATE_BACKOFF_SECONDS * attempt)
    if watch is not None:
        watch.waiting_to_send = False


@contextlib.contextmanager
def nothing_sent_yet() -> Iterator[None]:
    """Mark a wait of an adapter before its create builds the first request.

    For the credentials step: a create cancelled inside this block cannot have reached
    the vendor. The mark stays when the block ends with an exception, so the caller
    reads it after a cancellation; it is cleared when the block completes. No effect
    outside a ``watch_create`` block, so fetches and cancels are not marked.
    """
    watch = _WATCH.get()
    if watch is not None:
        watch.waiting_to_send = True
    yield
    if watch is not None:
        watch.waiting_to_send = False


@contextlib.contextmanager
def watch_create() -> Iterator[CreateWatch]:
    """A ``CreateWatch`` that the creates awaited inside this block fill in."""
    watch = CreateWatch()
    token = _WATCH.set(watch)
    try:
        yield watch
    finally:
        _WATCH.reset(token)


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


def raw_budget(limit: int) -> int:
    """The raw (still compressed) bytes read for an answer decoded within ``limit``.

    For data it cannot compress, a deflate encoder falls back to stored blocks, 5 bytes
    per 65535 (under 0.01 percent; zlib's own bound at any level is about 0.03 percent),
    and a fixed-Huffman block is at most 12.5 percent larger, as literals above 143 take
    9 bits. An eighth of the limit plus ``_RAW_OVERHEAD`` covers either with the framing
    and flush markers, so an answer within the decoded limit is not refused for its raw
    size; input that decodes to (almost) nothing reaches this budget first.
    """
    return limit + limit // 8 + _RAW_OVERHEAD


class _TooLarge(Exception):
    def __init__(self, size: int, head: bytes, *, raw: bool = False) -> None:
        super().__init__(size)
        self.size = size
        self.head = head
        # True when the raw bytes passed ``raw_budget``, not the decoded bytes the limit.
        self.raw = raw


class _Undecodable(Exception):
    """The answer's content coding is not accepted, or its compressed data is malformed.

    ``head`` is the start of what was decoded before the body was refused, kept to look
    for the vendor id of a create answer. ``keep`` limits it when zlib found the data
    itself corrupt (a bad block, CRC32, ISIZE or Adler-32): then only the output of the
    gzip members that ended with a matching trailer counts, none for a corrupt first
    member, because the bytes of the corrupt member are known to be wrong. A body cut
    short or followed by stray bytes is only unverified, as the start of an oversized
    answer is, so all of its decoded start counts (``keep`` None). Both depend on the
    bytes alone, never on how the body was split into reads.
    """

    head = b""

    def __init__(self, message: str, *, keep: int | None = None) -> None:
        super().__init__(message)
        self.keep = keep


class _BrokenOff(Exception):
    """The connection failed while a body was read; ``head`` is the decoded start."""

    def __init__(self, error: httpx.TransportError, head: bytes) -> None:
        super().__init__(str(error))
        self.error = error
        self.head = head


class _Inflater:
    """gzip or deflate decoding that never returns more than the budget it is given.

    The compressed stream must be complete: ``finish`` refuses a body that stops before
    the end of its stream, and zlib checks the gzip CRC32 and ISIZE and the zlib Adler-32
    when it reaches them. A gzip body is a series of members (RFC 1952 section 2.2, the
    format RFC 9110 section 8.4.1.3 names for the gzip coding), so a further member is
    decoded as part of the same answer, under the same budgets. Anything else after the
    end of the stream is malformed: bytes after a gzip member that are not a member, more
    than ``MAX_GZIP_MEMBERS`` members, and any byte after a deflate stream, which is one
    zlib stream (RFC 9110 section 8.4.1.2).
    """

    def __init__(self, coding: str) -> None:
        self._gzip = coding in _GZIP
        self._z = zlib.decompressobj(_GZIP_WBITS if self._gzip else _ZLIB_WBITS)
        # deflate should be zlib-wrapped, but some servers send raw deflate: try the
        # wrapper first and fall back while zlib has not yet accepted its two header
        # bytes, as httpx does. The bytes fed so far are kept to decode them again.
        self._probe: bytes | None = None if self._gzip else b""
        self._fed = False
        self._members = 1
        # Bytes decoded so far, and those of the members that ended with a matching
        # trailer (all of them up to the last stream end).
        self._decoded = 0
        self._verified = 0

    def decode(self, data: bytes | memoryview, budget: int) -> bytes:
        """At most ``budget`` bytes decoded from ``data``; the rest is in ``pending``."""
        if self._z.eof:
            if not self._gzip:
                raise _Undecodable("compressed answer has data after the end of its stream")
            self._members += 1
            if self._members > MAX_GZIP_MEMBERS:
                raise _Undecodable(
                    f"compressed answer has more than {MAX_GZIP_MEMBERS} gzip members"
                )
            self._z = zlib.decompressobj(_GZIP_WBITS)  # the next gzip member
        self._fed = True
        try:
            out = self._z.decompress(data, budget)
        except zlib.error as exc:
            # Raised for the input as a whole, whatever part of it this read holds; the
            # output of this call is lost, which is why ``keep`` counts whole members.
            if self._members > 1:
                raise _Undecodable(
                    f"compressed answer is corrupt after its first gzip member ({exc})",
                    keep=self._verified,
                ) from None
            if self._probe is None:
                raise _Undecodable(f"compressed answer is corrupt ({exc})", keep=0) from None
            replay = self._probe + bytes(data)
            self._probe = None
            self._z = zlib.decompressobj(_RAW_DEFLATE_WBITS)
            return self.decode(replay, budget)
        if self._probe is not None:
            seen = len(self._probe) + len(data)
            self._probe = None if seen >= _ZLIB_HEADER_BYTES else self._probe + bytes(data)
        self._decoded += len(out)
        if self._z.eof:
            self._verified = self._decoded
        return out

    @property
    def pending(self) -> bytes:
        # Input the last call left undecoded: the rest past its budget, or, at the end of
        # a stream, the bytes after it, which the next ``decode`` takes as the next gzip
        # member or refuses. Either is at most one input step.
        return self._z.unused_data if self._z.eof else self._z.unconsumed_tail

    def finish(self) -> None:
        """Refuse a body that ended before the end of its compressed stream."""
        if self._fed and not self._z.eof:
            raise _Undecodable("compressed answer ends before the end of its stream")


def _with_accept_encoding(headers: dict[str, str]) -> dict[str, str]:
    kept = {k: v for k, v in headers.items() if k.lower() != "accept-encoding"}
    return {**kept, "Accept-Encoding": ACCEPT_ENCODING}


async def _read_capped(
    response: httpx.Response, limit: int, *, watch: CreateWatch | None = None
) -> bytes | bytearray:
    """The decoded body, or ``_TooLarge`` as soon as it passes ``limit`` bytes.

    The raw bytes are decoded here, not by httpx, and no decompression step may return
    more than the bytes left under the limit plus one (to tell "over" from "exactly
    the limit"), so the memory held stays about twice the limit whatever the ratio.
    At most ``raw_budget(limit)`` raw bytes are decoded, empty decoder output is not
    kept, and a compressed body must end at the end of its stream.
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
        content = response.content
        if len(content) > limit:
            raise _TooLarge(len(content), content[:HEAD_BYTES])
        return content
    inflater = _Inflater(codings[0]) if codings else None
    # Without content coding the declared length is the decoded length: refuse after
    # reading only the head.
    declared_over = inflater is None and declared.isdigit() and int(declared) > limit
    # Without content coding the raw bytes are the decoded bytes, so the limit comes first.
    budget = raw_budget(limit)
    # One buffer for the decoded body: it holds at most limit + 1 bytes (plus the
    # allocator's growth margin), however small the reads or decoder outputs are.
    body = bytearray()
    size = 0
    wire = 0
    try:
        async for raw in response.aiter_raw():
            wire += len(raw)
            if inflater is None:
                body += raw
                size = len(body)
            else:
                # Only the bytes within the raw budget are decoded, so the decoded start (and
                # a vendor id in it) is kept when the budget runs out. Fed in steps, so the
                # undecoded rest zlib copies out stays small too.
                view = memoryview(raw)[: len(raw) - max(0, wire - budget)]
                for start in range(0, len(view), _INPUT_STEP):
                    pending: bytes | memoryview = view[start : start + _INPUT_STEP]
                    while pending and size <= limit:
                        part = inflater.decode(pending, limit + 1 - size)
                        rest = inflater.pending
                        if not part and len(rest) >= len(pending):
                            raise _Undecodable("compressed answer made no progress")
                        pending = rest
                        body += part
                        size = len(body)
                    if size > limit:
                        break
            if size > limit or wire > budget or (declared_over and size >= HEAD_BYTES):
                break
        if size > limit or declared_over:
            seen = max(size, int(declared) if declared_over else 0)
            raise _TooLarge(seen, _start(body, HEAD_BYTES))
        if wire > budget:
            raise _TooLarge(wire, _start(body, HEAD_BYTES), raw=True)
        if inflater is not None:
            inflater.finish()
    except _Undecodable as exc:
        kept = HEAD_BYTES if exc.keep is None else min(exc.keep, HEAD_BYTES)
        exc.head = _start(body, kept)
        raise
    except httpx.TransportError as exc:
        # What arrived before the failure is unverified, not known wrong, as for a body
        # cut short: its start may still name the turn.
        raise _BrokenOff(exc, _start(body, HEAD_BYTES)) from exc
    except asyncio.CancelledError:
        # The same for a read that is cancelled: the caller records the turn by this id.
        if watch is not None:
            watch.vendor_id = top_level_id(_start(body, HEAD_BYTES))
        raise
    # Returned as it is: a copy into bytes would hold the body twice.
    return body


def _start(body: bytearray, size: int) -> bytes:
    # Through a view, so only the start is copied, once.
    with memoryview(body) as view:
        return bytes(view[:size])


def _too_large(action: str, exc: _TooLarge, limit: int, *, created: bool) -> ProviderError:
    if exc.raw:
        text = (
            f"{action} answer is larger than {LIMIT_NAME} allows (limit {limit} bytes "
            f"decoded, {raw_budget(limit)} bytes as sent; answer at least {exc.size} bytes "
            "as sent)"
        )
    else:
        text = (
            f"{action} answer is larger than {LIMIT_NAME} (limit {limit} bytes, answer at "
            f"least {exc.size} bytes)"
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


def _within_depth(data: bytes | bytearray, limit: int) -> bool:
    """Whether no array or object in ``data`` is nested deeper than ``limit``.

    The body is walked in ``_DEPTH_BLOCK`` blocks, with the string state carried from
    one block to the next. In each block, escaped backslashes and then escaped quotes
    are taken out (a backslash left at the block end escapes the first byte of the next
    block), so every quote left delimits a string; then only quotes and brackets are
    kept, without adjacent quote pairs. A block without brackets only flips the string
    state by its quote count. In the others, the brackets outside strings become +1 and
    -1 steps whose running sum, carried across blocks, is the depth. Each step runs in C
    on one block, so the check holds well under 1 MiB beside the body (json.loads needs
    several times the body) and stops at the first block past the limit. For a body
    that is not valid JSON the answer does not matter: the parser refuses it anyway.
    """
    depth = 0
    in_string = False
    escaped = False
    with memoryview(data) as view:
        for start in range(0, len(view), _DEPTH_BLOCK):
            block = bytes(view[start : start + _DEPTH_BLOCK])
            if escaped:
                block, escaped = block[1:], False
            block = block.replace(b"\\\\", b"").replace(b'\\"', b"")
            if block.endswith(b"\\"):
                block, escaped = block[:-1], True
            # Two adjacent quotes open and close an empty string, or close one string
            # and open the next: dropping them keeps the string state of every byte.
            kept = block.translate(None, _NOT_QUOTE_OR_BRACKET).replace(b'""', b"")
            quotes = kept.count(b'"')
            if quotes == len(kept):
                in_string ^= quotes % 2 == 1
                continue
            if quotes:
                pieces = kept.split(b'"')
                outside = b"".join(pieces[1 if in_string else 0 :: 2])
                in_string ^= len(pieces) % 2 == 0
            elif in_string:
                continue
            else:
                outside = kept
            steps = outside.translate(_BRACKET_STEP)
            if steps:
                with memoryview(steps) as signed:
                    sums = list(itertools.accumulate(signed.cast("b"), initial=depth))
                if max(sums) > limit:
                    return False
                depth = sums[-1]
    return True


def _diagnostic(raw: bytes | bytearray | None) -> Any:
    """The parsed diagnostic body of a non-2xx answer, or None when it is not usable."""
    if not raw or not _within_depth(raw, _ERROR_DEPTH):
        return None
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):
        return None


def vendor_error(status_code: int, raw: bytes | bytearray | None, action: str) -> ProviderError:
    message = f"HTTP {status_code}"
    body = _diagnostic(raw)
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
) -> bytes | bytearray:
    """The body of a 2xx answer within ``limit``; a vendor error otherwise."""
    if not 200 <= response.status_code < 300:
        # The status is the answer; the body only adds the vendor's text.
        try:
            raw: bytes | bytearray | None = await _read_capped(response, ERROR_BODY_BYTES)
        except (_TooLarge, _Undecodable, _BrokenOff):
            raw = None
        raise vendor_error(response.status_code, raw, action)
    try:
        return await _read_capped(response, limit, watch=_WATCH.get() if created else None)
    except _TooLarge as exc:
        raise _too_large(action, exc, limit, created=created) from None
    except _BrokenOff as exc:
        vendor_id = top_level_id(exc.head) if created else None
        if vendor_id is not None:
            reason = f"the connection failed while it was read ({type(exc.error).__name__})"
            raise _accepted_unread(action, vendor_id, reason) from exc.error
        raise exc.error from None
    except _Undecodable as exc:
        vendor_id = top_level_id(exc.head) if created else None
        if vendor_id is not None:
            raise _accepted_unread(action, vendor_id, str(exc)) from None
        unknown = "; outcome unknown, check the vendor console" if created else ""
        raise ProviderError(
            sanitise(f"{action} failed, {exc}{unknown}") or action, outcome_unknown=created
        ) from None


def _accepted_unread(action: str, vendor_id: str, reason: str) -> ProviderError:
    """A 2xx create answer that could not be read, but whose decoded start names the turn.

    As for an oversized create answer (``_too_large``): the body is not used, but the
    vendor accepted the turn under this id, so the caller keeps the id and retrieves the
    status (handle_from_create's contract) instead of recording an unknown outcome.
    """
    return ProviderError(
        sanitise(
            f"{action} answer for vendor id {vendor_id} could not be read: {reason}; "
            "the vendor accepted the turn, its status is unknown"
        )
        or action,
        outcome_unknown=True,
        vendor_id=vendor_id,
    )


def json_body(raw: bytes | bytearray, action: str, *, created: bool = False) -> dict[str, Any]:
    """Parse a vendor answer. ``created``: a 2xx to a create may mean a started job."""
    try:
        if not _within_depth(raw, ANSWER_DEPTH):
            raise ValueError(f"nested deeper than {ANSWER_DEPTH} levels")
        data = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        # RecursionError: nesting deeper than the parser's recursion limit, kept in case
        # a parser recurses below ANSWER_DEPTH.
        vendor_id = top_level_id(bytes(raw[:HEAD_BYTES])) if created else None
        if vendor_id is not None:
            raise _accepted_unread(action, vendor_id, "the answer is not JSON") from exc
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
    # Attempts are repeated only after an unsent request or a 429, so when the last one
    # is unsent, every earlier one was unsent or refused: nothing started either way.
    refused = False
    for attempt in range(1, CREATE_ATTEMPTS + 1):
        last = attempt == CREATE_ATTEMPTS
        try:
            async with client.stream(
                "POST", url, json=body, headers=_with_accept_encoding(headers)
            ) as response:
                if response.status_code == 429 and not last:
                    refused = True
                    raw = None
                else:
                    # The id is noted before the response is closed, which may still be
                    # cancelled (CreateWatch).
                    try:
                        raw = await _read_answer(response, max_bytes, "create", created=True)
                    except ProviderError as exc:
                        _noted(exc.vendor_id)
                        raise
                    _noted(top_level_id(bytes(raw[:HEAD_BYTES])))
        except _UNSENT as exc:
            if last and refused:
                # The vendor's own refusal is the answer that reached the broker.
                raise ProviderError(
                    sanitise(f"create failed, HTTP 429, then could not connect: {exc}") or "",
                    status_code=429,
                ) from exc
            if last:
                raise ProviderError(
                    sanitise(f"create failed, could not connect: {exc}; nothing was sent") or "",
                    not_sent=True,
                ) from exc
            await _backoff(attempt, refused)
            continue
        except httpx.TransportError as exc:
            # Also a read that breaks off after the answer started: the vendor has it.
            raise ProviderError(
                "create outcome unknown (the request may have reached the vendor); "
                "not retried to avoid a duplicate billed job",
                outcome_unknown=True,
            ) from exc
        if raw is None:
            await _backoff(attempt, refused)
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
        raise ProviderError(
            sanitise(f"{action} failed: {type(exc).__name__}") or action,
            not_sent=isinstance(exc, _UNSENT),
        ) from exc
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
        raise ProviderError(
            sanitise(f"{action} failed: {type(exc).__name__}") or action,
            not_sent=isinstance(exc, _UNSENT),
        ) from exc
    return json_body(raw, action)


def new_client(timeout: httpx.Timeout = DEFAULT_TIMEOUT) -> httpx.AsyncClient:
    # Vendor calls honour HTTPS_PROXY and custom CA settings from the environment.
    return httpx.AsyncClient(timeout=timeout, follow_redirects=False)
