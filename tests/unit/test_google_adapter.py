import json

import pytest
import respx
from conftest import fixture
from pydantic import SecretStr

from deferred_broker.providers.base import ProviderError, ToolResult, TurnRequest
from deferred_broker.providers.google import (
    GoogleProvider,
    StaticToken,
    build_body,
    parse_interaction,
    parse_usage,
)
from deferred_broker.states import JobState

BASE = "https://google.test/v1"
ROOT = f"{BASE}/projects/proj-1/locations/global/interactions"
TOKEN = SecretStr("ya29.test-token")


def provider() -> GoogleProvider:
    return GoogleProvider("proj-1", StaticToken(TOKEN), base_url=BASE)


def test_create_body_matches_sample():
    sample = fixture("google/create_request.json")
    body = build_body(TurnRequest(model=sample["model"], tier="deferred", input=sample["input"]))
    assert body == sample


def test_followup_body_matches_sample():
    sample = fixture("google/followup_request.json")
    body = build_body(
        TurnRequest(model=sample["model"], tier="deferred", input=sample["input"]),
        previous_interaction_id=sample["previous_interaction_id"],
    )
    assert body == sample


def test_function_result_body():
    body = build_body(
        TurnRequest(
            model="gemini-4-argon", tier="deferred", tool_results=(ToolResult("fc_1", "9.99"),)
        ),
        previous_interaction_id="v1_prev",
    )
    assert body["input"] == [{"type": "function_result", "call_id": "fc_1", "result": "9.99"}]
    assert body["previous_interaction_id"] == "v1_prev"
    assert body["service_tier"] == "deferred" and body["store"] is True


def test_resume_body_omits_input():
    body = build_body(
        TurnRequest(
            model="gemini-4-argon",
            tier="deferred",
            continuation_token="tok",
            max_output_tokens=2048,
        ),
        previous_interaction_id="v1_prev",
    )
    assert "input" not in body
    assert body["continuation_token"] == "tok"
    assert body["generation_config"] == {"max_output_tokens": 2048}


def test_parse_recorded_samples():
    created = parse_interaction(fixture("google/create_response.json"))
    assert created.state is JobState.QUEUED
    done = parse_interaction(fixture("google/get_completed.json"))
    assert done.state is JobState.COMPLETED
    assert done.output_text.startswith("Exponential backoff increases")
    assert done.usage is not None
    assert (done.usage.input_tokens, done.usage.output_tokens) == (27, 41)
    assert parse_interaction(fixture("google/cancel_response.json")).state is JobState.CANCELLED
    ref = parse_interaction(fixture("google/cancel_response_reference.json"))
    assert ref.state is JobState.CANCELLED


def test_usage_samples_with_thinking_and_tool_use():
    deep = parse_usage(fixture("google/usage_deep_research.json")["usage"])
    assert deep is not None
    assert (deep.input_tokens, deep.output_tokens, deep.thinking_tokens) == (20, 1000, 500)
    assert deep.total() == 1520
    sse = parse_usage(fixture("google/sse_completed_interaction.json")["interaction"]["usage"])
    assert sse is not None and sse.total() == 790


def test_requires_action_and_tool_calls():
    status = parse_interaction(fixture("google/derived_get_requires_action.json"))
    assert status.state is JobState.REQUIRES_ACTION
    call = status.tool_calls[0]
    assert call.call_id == "fc_derived_1" and call.name == "get_price"
    assert json.loads(call.arguments) == {"sku": "A-100"}


@pytest.mark.parametrize(
    "name", ["derived_get_failed_errors.json", "derived_get_failed_error.json"]
)
def test_error_and_errors_are_both_read(name):
    status = parse_interaction(fixture(f"google/{name}"))
    assert status.state is JobState.FAILED
    assert status.error == "derived-example: derived example message"


def test_requires_continuation_and_unknown_status():
    resume = parse_interaction({"status": "requires_continuation", "continuation_token": "tok"})
    assert resume.state is JobState.REQUIRES_CONTINUATION
    assert resume.continuation_token == "tok"
    assert parse_interaction({"status": "brand_new"}).state is JobState.IN_PROGRESS


def test_all_documented_statuses_map():
    for status, state in [
        ("queued", JobState.QUEUED),
        ("in_progress", JobState.IN_PROGRESS),
        ("requires_action", JobState.REQUIRES_ACTION),
        ("requires_continuation", JobState.REQUIRES_CONTINUATION),
        ("completed", JobState.COMPLETED),
        ("incomplete", JobState.INCOMPLETE),
        ("failed", JobState.FAILED),
        ("cancelled", JobState.CANCELLED),
    ]:
        assert parse_interaction({"status": status}).state is state


@respx.mock
async def test_round_trip_against_global_endpoint():
    created = fixture("google/create_response.json")
    vid = created["id"]
    create = respx.post(ROOT).respond(200, json=created)
    respx.get(f"{ROOT}/{vid}").respond(200, json=fixture("google/get_completed.json"))
    respx.post(f"{ROOT}/{vid}/cancel").respond(200, json=fixture("google/cancel_response.json"))
    p = provider()
    handle = await p.submit(TurnRequest(model="gemini-4-argon", tier="deferred", input="hi"))
    assert handle.vendor_id == vid
    assert create.calls.last.request.headers["authorization"] == "Bearer ya29.test-token"
    assert (await p.fetch(vid)).state is JobState.COMPLETED
    assert (await p.cancel(vid)).state is JobState.CANCELLED
    await p.aclose()


def test_production_endpoint_is_global():
    p = GoogleProvider("proj-1", StaticToken(TOKEN))
    assert p._root == (
        "https://aiplatform.googleapis.com/v1/projects/proj-1/locations/global/interactions"
    )


@respx.mock
async def test_cancel_conflict_is_409():
    respx.post(f"{ROOT}/v1_x/cancel").respond(
        409, json=fixture("google/derived_error_aborted.json")
    )
    with pytest.raises(ProviderError) as info:
        await provider().cancel("v1_x")
    assert info.value.status_code == 409
    assert "aborted" in info.value.message


class FakeCredentials:
    def __init__(self) -> None:
        self.valid = False
        self.token = None
        self.refreshes = 0

    def refresh(self, request) -> None:
        self.refreshes += 1
        self.token = f"ya29.refreshed-{self.refreshes}"
        self.valid = True


async def test_adc_token_refreshes_when_invalid(monkeypatch):
    import importlib
    import types

    from deferred_broker.providers import google

    creds = FakeCredentials()
    auth = types.SimpleNamespace(default=lambda scopes: (creds, "proj"))
    transport = types.SimpleNamespace(Request=lambda: object())
    modules = {"google.auth": auth, "google.auth.transport.requests": transport}
    monkeypatch.setattr(importlib, "import_module", lambda name: modules[name])
    source = google.AdcToken()
    assert await source.token() == "ya29.refreshed-1"
    assert await source.token() == "ya29.refreshed-1"
    creds.valid = False
    assert await source.token() == "ya29.refreshed-2"


def test_adc_without_extra_is_a_clear_error(monkeypatch):
    import importlib

    from deferred_broker.providers import google

    def missing(name):
        raise ImportError(name)

    monkeypatch.setattr(importlib, "import_module", missing)
    with pytest.raises(RuntimeError, match="google"):
        google.AdcToken()


def test_tools_and_vendor_options_on_first_turn_and_follow_up():
    tools = tuple(fixture("google/function_tool.json"))
    options = {
        "generation_config": {"temperature": 0.2, "tool_choice": "auto"},
        "response_format": {"type": "object"},
    }
    first = build_body(
        TurnRequest(
            model="gemini-3.8-flash",
            tier="deferred",
            input="What is the stock price of GOOG?",
            instructions="Answer with the tool result only.",
            max_output_tokens=512,
            tools=tools,
            vendor_options=options,
        )
    )
    assert first["tools"] == list(tools)
    # Merged with the broker's max_output_tokens.
    assert first["generation_config"] == {
        "temperature": 0.2,
        "tool_choice": "auto",
        "max_output_tokens": 512,
    }
    assert first["response_format"] == {"type": "object"}
    follow_up = build_body(
        TurnRequest(
            model="gemini-3.8-flash",
            tier="deferred",
            instructions="Answer with the tool result only.",
            max_output_tokens=512,
            tool_results=(ToolResult("fc_derived_stock_price", '{"price": 175.5}'),),
            tools=tools,
            vendor_options=options,
        ),
        previous_interaction_id="v1_derived_stock_price",
    )
    # Turn-scoped fields don't carry over on Google, so all of them are sent again.
    assert follow_up["tools"] == list(tools)
    assert follow_up["system_instruction"] == "Answer with the tool result only."
    assert follow_up["generation_config"] == first["generation_config"]
    assert follow_up["input"] == [
        {
            "type": "function_result",
            "call_id": "fc_derived_stock_price",
            "result": '{"price": 175.5}',
        }
    ]
    assert options["generation_config"] == {"temperature": 0.2, "tool_choice": "auto"}


def test_broker_max_output_tokens_wins_over_generation_config():
    body = build_body(
        TurnRequest(
            model="gemini-4-argon",
            tier="deferred",
            input="hi",
            max_output_tokens=64,
            vendor_options={"generation_config": {"max_output_tokens": 99999}},
        )
    )
    assert body["generation_config"] == {"max_output_tokens": 64}


def test_vendor_option_allowlist():
    from deferred_broker.providers.google import check_vendor_options

    check_vendor_options(
        {
            "response_format": {"type": "object"},
            "generation_config": {
                "temperature": 1,
                "top_p": 0.9,
                "seed": 7,
                "stop_sequences": ["END"],
                "thinking_level": "low",
                "thinking_summaries": "none",
                "tool_choice": "auto",
            },
        }
    )
    for key in (
        "model",
        "input",
        "background",
        "store",
        "service_tier",
        "stream",
        "previous_interaction_id",
        "continuation_token",
        "system_instruction",
        "tools",
        "tool_choice",
    ):
        with pytest.raises(ValueError, match="allowed: generation_config, response_format"):
            check_vendor_options({key: 1})
    with pytest.raises(ValueError, match="allowed: seed, stop_sequences"):
        check_vendor_options({"generation_config": {"max_output_tokens": 10}})
    with pytest.raises(ValueError, match="must be an object"):
        check_vendor_options({"generation_config": "hot"})


def test_documented_function_call_sample_is_requires_action():
    status = parse_interaction(fixture("google/derived_get_requires_action_stock.json"))
    assert status.state is JobState.REQUIRES_ACTION
    [call] = status.tool_calls
    assert (call.call_id, call.name) == ("fc_derived_stock_price", "get_stock_price")
    assert json.loads(call.arguments) == {"ticker": "GOOG"}
