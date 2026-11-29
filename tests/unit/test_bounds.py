"""Response-side bounds (finding F19): the job list reads summary columns only, job
detail reads a bounded slice of the history, vendor answers are read up to a byte limit,
tool declarations are bounded in nesting and size, and the inbound webhook id table has
a row cap."""

from __future__ import annotations

import gzip
import json
import tracemalloc

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from deferred_broker.config import Settings
from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.google import GoogleProvider, StaticToken
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState
from deferred_broker.store import INBOUND_IDS_MAX, Delivery, Job, JobHead, Store
from deferred_broker.tool_policy import (
    TOOLS_MAX_BYTES,
    TOOLS_MAX_DEPTH,
    check_tool_bounds,
    nesting_depth,
)

NOW = 1_800_000_000.0
KIB = 1024
MIB = 1024 * KIB


def make_job(i: int, tools=None, webhook_url=None) -> Job:
    return Job(
        id=f"job_{i:06d}",
        provider="fake",
        model="fake-ok",
        tier="soonest",
        state=JobState.COMPLETED,
        created_at=NOW + i,
        updated_at=NOW + i,
        deadline=None,
        worst_case_finish=NOW + i,
        turns_expected=1,
        max_output_tokens=64,
        instructions="instructions " * 100,
        webhook_url=webhook_url,
        metadata={"k": "v"},
        decision_reason="r",
        estimate={"big": "e" * 2000},
        continuation_id=None,
        last_error=None,
        tools=tools,
    )


def big_tools(kib: int) -> list[dict]:
    props = {f"p{i}": {"type": "string", "description": "x" * 200} for i in range(kib * 4)}
    return [
        {"type": "function", "name": "f", "parameters": {"type": "object", "properties": props}}
    ]


def nested(depth: int) -> dict:
    node: dict = {}
    for _ in range(depth - 1):
        node = {"a": node}
    return node


# GET /jobs reads summary columns only


def test_list_jobs_does_not_read_tools_or_other_large_columns(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    with store.transaction():
        for i in range(3):
            store.insert_job(make_job(i, tools=big_tools(1)))
    statements: list[str] = []
    store._conn.set_trace_callback(statements.append)
    [summary, *_] = store.list_jobs(limit=10)
    store._conn.set_trace_callback(None)
    query = next(s for s in statements if "FROM jobs j" in s)
    for column in ("tools", "vendor_options", "estimate", "instructions", "decision_reason"):
        assert f"j.{column}" not in query and "j.*" not in query
    assert isinstance(summary.job, JobHead)
    assert not hasattr(summary.job, "tools")
    assert summary.job.id == "job_000002" and summary.job.metadata == {"k": "v"}


def test_a_full_page_of_jobs_with_large_tools_stays_small_in_memory(tmp_path):
    # Pre-fix: 201 rows with 193 KiB of tools each took a peak of 123.5 MiB (repro).
    store = Store(str(tmp_path / "db.sqlite"))
    tools = big_tools(200)
    with store.transaction():
        for i in range(201):
            store.insert_job(make_job(i, tools=tools))
    tracemalloc.start()
    rows = store.list_jobs(limit=201)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert len(rows) == 201
    assert peak < 4 * MIB, peak


# Job detail reads a bounded slice


def seeded_history(store: Store, turns: int, deliveries: int) -> Job:
    job = make_job(0, webhook_url="https://hooks.example.com/x")
    store.insert_job(job)
    with store.transaction():
        for seq in range(1, turns + 1):
            turn = store.insert_turn(job.id, seq, 0.0, NOW + seq)
            store.update_turn(
                turn.id,
                state=JobState.COMPLETED,
                vendor_id=f"v{seq}" if seq != turns else None,
                finished_at=NOW + seq * 10,
                overdue=seq == turns,
            )
        for n in range(1, deliveries + 1):
            store.insert_delivery(
                Delivery(
                    id=f"msg_{n:04d}",
                    job_id=job.id,
                    event_type="job.completed",
                    payload="p" * 1000,
                    state="delivered",
                    attempts=1,
                    next_attempt_at=NOW,
                    created_at=NOW + n,
                    last_status=200,
                    last_error=None,
                    delivered_at=NOW + n,
                )
            )
    return job


def test_turn_stats_cover_all_turns_without_loading_them(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    job = seeded_history(store, 30, 0)
    stats = store.turn_stats(job.id)
    assert stats.count == 30
    assert stats.overdue is True  # the latest turn
    # The latest turn has no vendor id, so it does not count, as in deadline_missed.
    assert stats.last_finished_at == NOW + 29 * 10
    empty = store.turn_stats("job_none")
    assert (empty.count, empty.overdue, empty.last_finished_at) == (0, False, None)


def test_recent_turns_and_pages(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    job = seeded_history(store, 30, 0)
    assert [t.seq for t in store.recent_turns(job.id, 5)] == [26, 27, 28, 29, 30]
    assert [t.seq for t in store.turns_after(job.id, 0, 3)] == [1, 2, 3]
    assert [t.seq for t in store.turns_after(job.id, 28, 10)] == [29, 30]
    assert store.latest_turn(job.id).seq == 30
    assert store.latest_turn("job_none") is None


def test_latest_turn_reads_one_row(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    job = seeded_history(store, 30, 0)
    statements: list[str] = []
    store._conn.set_trace_callback(statements.append)
    store.latest_turn(job.id)
    store._conn.set_trace_callback(None)
    assert any("LIMIT 1" in s for s in statements)


def test_delivery_heads_page_without_payloads(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    job = seeded_history(store, 1, 7)
    assert store.delivery_count(job.id) == 7
    latest = store.delivery_heads(job.id, 3, latest=True)
    assert [d.id for d in latest] == ["msg_0005", "msg_0006", "msg_0007"]
    assert not hasattr(latest[0], "payload")
    first = store.delivery_heads(job.id, 3)
    assert [d.id for d in first] == ["msg_0001", "msg_0002", "msg_0003"]
    after = (first[-1].created_at, first[-1].id)
    assert [d.id for d in store.delivery_heads(job.id, 3, after=after)] == [
        "msg_0004",
        "msg_0005",
        "msg_0006",
    ]


# Vendor answers are read up to a byte limit


class Streamed(httpx.AsyncByteStream):
    """A response body that counts how much of it the client pulled."""

    def __init__(self, total: int, chunk: int = 16 * KIB, prefix: bytes = b"") -> None:
        self.total = total
        self.chunk = chunk
        self.prefix = prefix
        self.sent = 0

    async def __aiter__(self):
        if self.prefix:
            self.sent += len(self.prefix)
            yield self.prefix
        while self.sent < self.total:
            part = b" " * min(self.chunk, self.total - self.sent)
            self.sent += len(part)
            yield part


def client_for(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_a_fetch_answer_over_the_limit_is_refused_while_streaming():
    body = Streamed(64 * MIB, prefix=b'{"id": "resp_1", "status": "in_progress", "x": "')

    def answer(request):
        return httpx.Response(200, stream=body)  # no Content-Length: chunked

    async with client_for(answer) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, "https://vendor.example/r", {}, max_bytes=1 * MIB)
    exc = caught.value
    assert exc.oversized and not exc.outcome_unknown
    assert "BROKER_VENDOR_MAX_RESPONSE_BYTES" in exc.message and "1048576" in exc.message
    # Pre-fix the whole 64 MiB was buffered (peak 128 MiB in the repro).
    assert body.sent <= 1 * MIB + body.chunk + len(body.prefix)


async def test_a_declared_length_over_the_limit_is_refused_after_the_head():
    body = Streamed(8 * MIB)

    def answer(request):
        return httpx.Response(200, stream=body, headers={"content-length": str(8 * MIB)})

    async with client_for(answer) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, "https://vendor.example/r", {}, max_bytes=1 * MIB)
    assert caught.value.oversized and str(8 * MIB) in caught.value.message
    assert body.sent <= vendor_http.HEAD_BYTES + body.chunk


async def test_the_limit_counts_decoded_bytes():
    raw = json.dumps({"id": "resp_1", "pad": "z" * (2 * MIB)}).encode()
    packed = gzip.compress(raw)
    assert len(packed) < 64 * KIB

    def answer(request):
        return httpx.Response(200, content=packed, headers={"content-encoding": "gzip"})

    async with client_for(answer) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, "https://vendor.example/r", {}, max_bytes=1 * MIB)
        assert caught.value.oversized
        data = await vendor_http.get(client, "https://vendor.example/r", {}, max_bytes=4 * MIB)
    assert data["id"] == "resp_1"


async def test_an_answer_within_the_limit_parses_as_before():
    def answer(request):
        return httpx.Response(200, json={"id": "resp_1", "status": "completed"})

    async with client_for(answer) as client:
        assert await vendor_http.get(client, "https://vendor.example/r", {}) == {
            "id": "resp_1",
            "status": "completed",
        }
        assert await vendor_http.post(client, "https://vendor.example/r", {}, "cancel") == {
            "id": "resp_1",
            "status": "completed",
        }


async def test_an_oversized_create_answer_keeps_a_leading_vendor_id():
    def leading(request):
        return httpx.Response(200, stream=Streamed(4 * MIB, prefix=b'{"id": "resp_big", "x": "'))

    def nested_first(request):
        return httpx.Response(200, stream=Streamed(4 * MIB, prefix=b'{"meta": {"id": "x"}, "'))

    async with client_for(leading) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, "https://vendor.example/c", {}, {}, max_bytes=MIB)
    exc = caught.value
    assert exc.vendor_id == "resp_big" and exc.outcome_unknown and exc.oversized
    async with client_for(nested_first) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.create(client, "https://vendor.example/c", {}, {}, max_bytes=MIB)
    exc = caught.value
    assert exc.vendor_id is None and exc.outcome_unknown and "outcome unknown" in exc.message


async def test_a_large_error_answer_is_reported_without_its_body():
    def answer(request):
        error = {"error": {"code": "big", "message": "m" * (128 * KIB)}}
        return httpx.Response(500, json=error)

    def small(request):
        return httpx.Response(400, json={"error": {"code": "bad", "message": "nope"}})

    async with client_for(answer) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, "https://vendor.example/r", {})
    assert caught.value.message == "fetch failed, HTTP 500" and caught.value.status_code == 500
    async with client_for(small) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, "https://vendor.example/r", {})
    assert caught.value.message == "fetch failed, HTTP 400: bad: nope"


async def test_an_answer_nested_past_the_parser_limit_is_a_provider_error():
    deep = b"[" * 200_000 + b"]" * 200_000

    def answer(request):
        return httpx.Response(200, content=deep)

    async with client_for(answer) as client:
        with pytest.raises(ProviderError) as caught:
            await vendor_http.get(client, "https://vendor.example/r", {})
    assert "not JSON" in caught.value.message


async def test_create_still_retries_a_429_without_reading_it(monkeypatch):
    monkeypatch.setattr(vendor_http, "CREATE_BACKOFF_SECONDS", 0.0)
    answers = [
        httpx.Response(429, stream=Streamed(64 * MIB)),
        httpx.Response(200, json={"id": "resp_1"}),
    ]

    def answer(request):
        return answers.pop(0)

    async with client_for(answer) as client:
        assert await vendor_http.create(client, "https://vendor.example/c", {}, {}) == {
            "id": "resp_1"
        }


async def test_adapters_pass_the_configured_limit():
    def answer(request):
        return httpx.Response(200, stream=Streamed(2 * MIB, prefix=b'{"id": "r", "x": "'))

    openai = OpenAIProvider(
        SecretStr("sk-test-abcdefgh"), client=client_for(answer), max_response_bytes=MIB
    )
    google = GoogleProvider(
        "p",
        StaticToken(SecretStr("tok-abcdefgh")),
        client=client_for(answer),
        max_response_bytes=MIB,
    )
    for provider in (openai, google):
        with pytest.raises(ProviderError) as caught:
            await provider.fetch("r")
        assert caught.value.oversized
        with pytest.raises(ProviderError) as caught:
            await provider.cancel("r")
        assert caught.value.oversized
        await provider.aclose()


def test_the_limit_setting_has_a_default_and_a_range():
    base = {"BROKER_API_TOKEN": "t" * 32}
    assert Settings.from_env(base).vendor_max_response_bytes == 16 * MIB
    assert (
        Settings.from_env(
            {**base, "BROKER_VENDOR_MAX_RESPONSE_BYTES": str(64 * KIB)}
        ).vendor_max_response_bytes
        == 64 * KIB
    )
    for bad in (str(64 * KIB - 1), str(256 * MIB + 1), "lots"):
        with pytest.raises(ValidationError) as caught:
            Settings.from_env({**base, "BROKER_VENDOR_MAX_RESPONSE_BYTES": bad})
        assert "BROKER_VENDOR_MAX_RESPONSE_BYTES" in str(caught.value)


# Tool declarations are bounded


def test_nesting_depth_is_iterative_and_counts_containers():
    assert nesting_depth("x") == 0
    assert nesting_depth({}) == 1
    assert nesting_depth({"a": [1, {"b": []}]}) == 4
    # Far past the recursion limit: no RecursionError, and it stops early.
    deep: list = []
    for _ in range(100_000):
        deep = [deep]
    assert nesting_depth(deep) == TOOLS_MAX_DEPTH + 1


def test_check_tool_bounds_names_the_limit():
    assert check_tool_bounds(None) is None
    assert check_tool_bounds([nested(TOOLS_MAX_DEPTH)]) is None
    message = check_tool_bounds([{"type": "function"}, nested(TOOLS_MAX_DEPTH + 1)])
    assert message is not None and "tools[1]" in message and str(TOOLS_MAX_DEPTH) in message
    message = check_tool_bounds(None, {"text": nested(TOOLS_MAX_DEPTH)})
    assert message is not None and "vendor_options.text" in message
    assert check_tool_bounds(None, {"text": nested(TOOLS_MAX_DEPTH - 1)}) is None
    message = check_tool_bounds(big_tools(TOOLS_MAX_BYTES // KIB * 2))
    assert message is not None and str(TOOLS_MAX_BYTES) in message
    assert check_tool_bounds(big_tools(32)) is None


# The inbound webhook id table has a row cap


def test_a_flood_of_distinct_ids_keeps_the_table_at_its_cap(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    extra = 300
    expires = NOW + 660
    with store.transaction():
        for n in range(INBOUND_IDS_MAX + extra):
            assert store.record_inbound_delivery("openai", f"wh_{n}", expires, NOW)
    count = store._conn.execute("SELECT COUNT(*) FROM inbound_deliveries").fetchone()[0]
    assert count == INBOUND_IDS_MAX
    # The newest ids are kept and still deduplicated; the oldest went first.
    newest = f"wh_{INBOUND_IDS_MAX + extra - 1}"
    assert not store.record_inbound_delivery("openai", newest, expires, NOW)
    assert store.record_inbound_delivery("openai", "wh_0", expires, NOW)  # evicted earlier
    # Expiry pruning still works as before.
    assert store.record_inbound_delivery("openai", "late", NOW + 2000, NOW + 1000)
    count = store._conn.execute("SELECT COUNT(*) FROM inbound_deliveries").fetchone()[0]
    assert count == 1
