import json

import httpx
import pytest
import respx
from conftest import fixture
from pydantic import SecretStr

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import ProviderError, ToolResult, TurnRequest
from deferred_broker.providers.openai import OpenAIProvider, build_body, parse_response
from deferred_broker.states import JobState

BASE = "https://openai.test/v1"
KEY = SecretStr("sk-test-key-abcdefgh")


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(vendor_http, "CREATE_BACKOFF_SECONDS", 0.0)


def provider() -> OpenAIProvider:
    return OpenAIProvider(KEY, base_url=BASE)


def test_body_for_window_tier():
    body = build_body(
        TurnRequest(
            model="gpt-6.2-astra",
            tier="8h",
            input="hello",
            max_output_tokens=64,
            continuation_id="broker-job_1",
        )
    )
    assert body == {
        "model": "gpt-6.2-astra",
        "background": True,
        "store": True,
        "service_tier": "default",
        "input": "hello",
        "max_output_tokens": 64,
        "background_options": {"completion_window": "8h", "continuation_id": "broker-job_1"},
    }
    assert "stream" not in body


def test_body_for_soonest_has_no_window_and_matches_sample():
    sample = fixture("openai/create_request.json")
    body = build_body(TurnRequest(model=sample["model"], tier="soonest", input=sample["input"]))
    assert {k: body[k] for k in sample} == sample
    assert "background_options" not in body


def test_followup_body_with_tool_results():
    body = build_body(
        TurnRequest(
            model="gpt-6.2-sol",
            tier="2h",
            tool_results=(ToolResult("call_abc123", '{"ok": true}'),),
            continuation_id="broker-job_1",
        ),
        previous_response_id="resp_1",
    )
    assert body["previous_response_id"] == "resp_1"
    assert body["input"] == [
        {"type": "function_call_output", "call_id": "call_abc123", "output": '{"ok": true}'}
    ]
    assert body["background_options"]["continuation_id"] == "broker-job_1"


def test_body_rejects_input_and_tool_results_together():
    with pytest.raises(ValueError, match="either"):
        build_body(
            TurnRequest(model="m", tier="2h", input="x", tool_results=(ToolResult("c", "o"),))
        )


def test_parse_recorded_completed():
    status = parse_response(fixture("openai/get_completed.json"))
    assert status.state is JobState.COMPLETED
    assert status.output_text == (
        "Silent circuits hum,  \nThoughts emerge in data streams,  \nDigital dawn breaks."
    )
    assert status.usage is not None
    assert (status.usage.input_tokens, status.usage.output_tokens) == (32, 18)


def test_parse_recorded_cancel():
    status = parse_response(fixture("openai/cancel_cancelled.json"))
    assert status.state is JobState.CANCELLED
    assert status.usage is None


def test_function_call_is_requires_action():
    status = parse_response(fixture("openai/derived_get_function_call.json"))
    assert status.state is JobState.REQUIRES_ACTION
    assert status.tool_calls[0].call_id == "call_abc123"
    assert status.tool_calls[0].name == "get_document"
    assert json.loads(status.tool_calls[0].arguments) == {"doc_id": "42"}


def test_incomplete_failed_and_unknown_status():
    inc = parse_response(fixture("openai/derived_get_incomplete.json"))
    assert inc.state is JobState.INCOMPLETE and inc.error == "incomplete: max_output_tokens"
    failed = parse_response(fixture("openai/derived_get_failed.json"))
    assert failed.state is JobState.FAILED and failed.error.startswith("server_error")
    odd = parse_response({"status": "something_new"})
    assert odd.state is JobState.IN_PROGRESS


def test_usage_details():
    status = parse_response(fixture("openai/derived_get_cached_usage.json"))
    u = status.usage
    assert u is not None
    assert (u.cached_input_tokens, u.cache_write_30m_tokens, u.cache_write_12h_tokens) == (
        1200,
        200,
        100,
    )
    assert u.reasoning_tokens == 150


@respx.mock
async def test_submit_fetch_cancel_round_trip():
    create = respx.post(f"{BASE}/responses").respond(
        200, json=fixture("openai/derived_create_queued.json")
    )
    rid = fixture("openai/get_completed.json")["id"]
    respx.get(f"{BASE}/responses/{rid}").respond(200, json=fixture("openai/get_completed.json"))
    respx.post(f"{BASE}/responses/{rid}/cancel").respond(
        200, json=fixture("openai/cancel_cancelled.json")
    )
    p = provider()
    handle = await p.submit(TurnRequest(model="gpt-6.2-astra", tier="2h", input="hi"))
    assert handle.vendor_id == rid and handle.status.state is JobState.QUEUED
    sent = create.calls.last.request
    assert sent.headers["authorization"] == f"Bearer {KEY.get_secret_value()}"
    assert json.loads(sent.content)["background_options"] == {"completion_window": "2h"}
    assert (await p.fetch(rid)).state is JobState.COMPLETED
    assert (await p.cancel(rid)).state is JobState.CANCELLED
    await p.aclose()


@respx.mock
async def test_submit_not_retried_after_read_timeout():
    route = respx.post(f"{BASE}/responses").mock(side_effect=httpx.ReadTimeout("slow"))
    with pytest.raises(ProviderError) as info:
        await provider().submit(TurnRequest(model="gpt-6.2-astra", tier="2h", input="hi"))
    assert info.value.outcome_unknown
    assert route.call_count == 1


@respx.mock
async def test_submit_not_retried_on_5xx():
    route = respx.post(f"{BASE}/responses").respond(500, json={"error": {"message": "boom"}})
    with pytest.raises(ProviderError) as info:
        await provider().submit(TurnRequest(model="gpt-6.2-astra", tier="2h", input="hi"))
    assert info.value.status_code == 500
    assert route.call_count == 1


@respx.mock
async def test_submit_retried_on_connect_error_and_429():
    queued = fixture("openai/derived_create_queued.json")
    route = respx.post(f"{BASE}/responses").mock(
        side_effect=[
            httpx.ConnectError("refused"),
            httpx.Response(429),
            httpx.Response(200, json=queued),
        ]
    )
    handle = await provider().submit(TurnRequest(model="gpt-6.2-astra", tier="2h", input="hi"))
    assert handle.vendor_id == queued["id"]
    assert route.call_count == 3


@respx.mock
async def test_cancel_4xx_keeps_status_code_and_sanitises():
    respx.post(f"{BASE}/responses/r1/cancel").respond(
        400, json={"error": {"code": "bad", "message": f"nope {KEY.get_secret_value()}"}}
    )
    with pytest.raises(ProviderError) as info:
        await provider().cancel("r1")
    assert info.value.status_code == 400
    assert KEY.get_secret_value() not in info.value.message


@respx.mock
async def test_vendor_id_is_path_quoted():
    route = respx.get(f"{BASE}/responses/a%2F..%2Fb").respond(
        200, json=fixture("openai/get_completed.json")
    )
    await provider().fetch("a/../b")
    assert route.called
