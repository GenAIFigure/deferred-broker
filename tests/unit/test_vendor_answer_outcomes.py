"""What a vendor call that fails part way tells the broker.

- A 2xx create answer whose start names the turn keeps that id when the rest of the body
  cannot be read: the connection breaks, the read times out, or the JSON is invalid.
- A non-2xx status is the vendor's answer as soon as its headers arrive; its diagnostic
  body is optional, bounded in size and nesting, and never changes the status.
- Only 2xx counts as a vendor answer: a redirect is not a created turn.
- A call that failed before its request was written (no pool slot, no connection, a
  proxy that refused the tunnel) is ``not_sent``; a create series is ``not_sent`` only
  when every attempt was.
"""

from __future__ import annotations

import gzip
import json

import httpx
import pytest

from deferred_broker import poller
from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError

URL = "https://vendor.example/r"
START = b'{"id": "resp_cut", "status": "queued", "output": ['


class BreaksOff(httpx.AsyncByteStream):
    """Yields ``parts``, then fails with ``error`` instead of ending the body."""

    def __init__(self, parts: list[bytes], error: Exception) -> None:
        self.parts = parts
        self.error = error

    async def __aiter__(self):
        for part in self.parts:
            yield part
        raise self.error


def client_for(*answers) -> httpx.AsyncClient:
    """Each call takes the next answer: a response factory, or an exception to raise."""
    queue = list(answers)

    def handler(request: httpx.Request) -> httpx.Response:
        answer = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(answer, Exception):
            raise answer
        return answer()

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def broken(status: int, parts: list[bytes], error: Exception, coding: str | None = None):
    headers = {"content-encoding": coding} if coding else {}
    return lambda: httpx.Response(status, stream=BreaksOff(parts, error), headers=headers)


def plain(status: int, body: bytes, coding: str | None = None):
    headers = {"content-encoding": coding} if coding else {}
    return lambda: httpx.Response(status, content=body, headers=headers)


async def create_error(*answers) -> ProviderError:
    async with client_for(*answers) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {})
    return caught.value


async def get_error(*answers) -> ProviderError:
    async with client_for(*answers) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, URL, {})
    return caught.value


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr(vendor_http, "CREATE_BACKOFF_SECONDS", 0.0)


# A 2xx create answer that cannot be read to its end


def gzip_start(data: bytes) -> bytes:
    # A gzip stream flushed after ``data``, without its end: what a reader has when the
    # connection breaks after the vendor sent the start of a compressed answer.
    import zlib

    packer = zlib.compressobj(6, zlib.DEFLATED, 31)
    return packer.compress(data) + packer.flush(zlib.Z_SYNC_FLUSH)


@pytest.mark.parametrize(
    "error", [httpx.ReadError("reset"), httpx.ReadTimeout("slow"), httpx.RemoteProtocolError("x")]
)
@pytest.mark.parametrize("coding", [None, "gzip"])
async def test_a_create_answer_that_breaks_off_after_its_id_keeps_the_id(error, coding):
    parts = [START] if coding is None else [gzip_start(START)]
    exc = await create_error(broken(200, parts, error, coding))
    assert exc.vendor_id == "resp_cut" and exc.outcome_unknown and not exc.not_sent
    assert "vendor id resp_cut" in exc.message and "accepted the turn" in exc.message


async def test_a_create_answer_that_breaks_off_inside_its_id_is_an_unknown_outcome():
    exc = await create_error(broken(200, [b'{"id": "resp_c'], httpx.ReadError("reset")))
    assert exc.vendor_id is None and exc.outcome_unknown and not exc.not_sent
    assert "not retried" in exc.message


async def test_a_fetch_answer_that_breaks_off_is_a_plain_failure():
    exc = await get_error(broken(200, [START], httpx.ReadError("reset")))
    assert exc.vendor_id is None and not exc.outcome_unknown and exc.status_code is None
    assert exc.message == "fetch failed: ReadError"


@pytest.mark.parametrize(
    "body",
    [
        b'{"id": "resp_cut", "status": }',
        b'{"id": "resp_cut", "status": "queued"',
        b'{"id": "resp_cut", "deep": ' + b"[" * 100_000 + b"]" * 100_000 + b"}",
    ],
)
async def test_a_complete_create_answer_that_is_not_json_keeps_its_id(body):
    exc = await create_error(plain(200, body))
    assert exc.vendor_id == "resp_cut" and exc.outcome_unknown


async def test_a_create_answer_that_is_not_an_object_has_no_id():
    exc = await create_error(plain(200, b'["resp_cut"]'))
    assert exc.vendor_id is None and exc.outcome_unknown


# A non-2xx status is the answer, whatever happens to its body


@pytest.mark.parametrize("error", [httpx.ReadTimeout("slow"), httpx.ReadError("reset")])
async def test_a_refused_create_keeps_its_status_when_the_diagnostic_body_breaks_off(error):
    exc = await create_error(broken(422, [b'{"error": {"mess'], error))
    assert exc.status_code == 422 and not exc.outcome_unknown and not exc.not_sent
    assert exc.message == "create failed, HTTP 422"


async def test_a_404_whose_body_breaks_off_still_counts_as_not_found():
    exc = await get_error(broken(404, [b'{"error": '], httpx.ReadTimeout("slow")))
    assert exc.status_code == 404
    assert poller.answer_kind(None, exc) == poller.NOT_FOUND


@pytest.mark.parametrize(
    "body",
    [
        b"[" * 60_000,
        b'{"error": {"message": "m", "details": ' + b"[" * 40 + b"]" * 40 + b"}}",
    ],
    ids=["past the recursion limit", "past the diagnostic depth"],
)
async def test_deeply_nested_diagnostic_json_leaves_the_status(body):
    exc = await get_error(plain(500, body))
    assert exc.status_code == 500 and exc.message == "fetch failed, HTTP 500"


async def test_a_shallow_diagnostic_body_still_names_the_error():
    body = json.dumps({"error": {"code": 422, "message": "bad", "details": [{"a": [1]}]}})
    exc = await get_error(plain(422, body.encode()))
    assert exc.message == "fetch failed, HTTP 422: 422: bad"


async def test_a_compressed_diagnostic_body_that_is_corrupt_leaves_the_status():
    exc = await create_error(plain(404, gzip.compress(b'{"error": {}}')[:-8], "gzip"))
    assert exc.status_code == 404 and not exc.outcome_unknown


@pytest.mark.parametrize("status", [301, 302, 307, 308])
async def test_a_redirect_is_not_a_created_turn(status):
    body = json.dumps({"id": "resp_moved", "status": "queued"}).encode()
    exc = await create_error(plain(status, body))
    assert exc.status_code == status and exc.vendor_id is None
    exc = await get_error(plain(status, body))
    assert exc.status_code == status and poller.answer_kind(None, exc) == poller.FAILED


# Requests that were never written


UNSENT = [
    httpx.PoolTimeout("no free connection"),
    httpx.ConnectError("refused"),
    httpx.ConnectTimeout("slow connect"),
    httpx.ProxyError("407 Proxy Authentication Required"),
]


@pytest.mark.parametrize("error", UNSENT, ids=lambda e: type(e).__name__)
async def test_a_create_that_never_got_a_connection_is_not_sent(error):
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise error

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, URL, {}, {})
    exc = caught.value
    assert calls == vendor_http.CREATE_ATTEMPTS
    assert exc.not_sent and not exc.outcome_unknown and exc.status_code is None


@pytest.mark.parametrize("error", UNSENT, ids=lambda e: type(e).__name__)
async def test_a_fetch_or_cancel_that_never_got_a_connection_is_not_sent(error):
    exc = await get_error(error)
    assert exc.not_sent and exc.status_code is None
    async with client_for(error) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.post(client, URL, {}, "cancel")
    assert caught.value.not_sent


@pytest.mark.parametrize(
    "error",
    [httpx.ReadTimeout("slow"), httpx.WriteError("broken"), httpx.RemoteProtocolError("x")],
    ids=lambda e: type(e).__name__,
)
async def test_a_call_that_failed_after_connecting_is_not_marked_unsent(error):
    exc = await create_error(error)
    assert exc.outcome_unknown and not exc.not_sent
    exc = await get_error(error)
    assert not exc.not_sent


async def test_a_series_with_one_attempt_that_may_have_been_sent_is_unknown():
    exc = await create_error(
        httpx.PoolTimeout("no slot"), httpx.WriteError("broken"), httpx.PoolTimeout("no slot")
    )
    assert exc.outcome_unknown and not exc.not_sent


async def test_a_series_refused_with_429_then_unsent_keeps_the_refusal():
    # The vendor refused the first attempt, the others never left: nothing started, and
    # the vendor's refusal is the answer to report.
    exc = await create_error(
        plain(429, b'{"error": {"message": "slow down"}}'),
        httpx.ConnectError("refused"),
        httpx.ConnectError("refused"),
    )
    assert exc.status_code == 429 and not exc.outcome_unknown and not exc.not_sent
