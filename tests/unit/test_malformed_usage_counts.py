"""A vendor token count that is not an integer from 0 to a trillion is unknown.

Such a usage object makes the turn's usage unknown (``uncounted``, never confirmed
money) while the vendor id and the outcome are kept. A trillion is the bound: a larger
count per turn is certainly malformed, and it keeps the ledger's token totals inside
SQLite's integers. Before, a count above the signed 64-bit range raised while the
accepted create was recorded, which rolled back the known vendor id, and a negative
count froze a negative confirmed cost.
"""

from __future__ import annotations

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import UNCONFIRMED, USAGE_UNCOUNTED
from deferred_broker.providers import google, openai
from deferred_broker.providers.openai import OpenAIProvider

OPENAI_BASE = "https://openai.test/v1"
TOO_LARGE = 9_223_372_036_854_775_808  # 2**63, one above SQLite's largest integer
LARGEST = 10**12  # the largest accepted count, a trillion tokens
INVALID = [TOO_LARGE, LARGEST + 1, -1, -10_000, True, False, 1.5, 10.0, "10", None, [], {}]


def openai_usage(**changes) -> dict:
    usage = dict(fixture("openai/get_completed.json")["usage"])
    usage.update(changes)
    return usage


# The adapters


@pytest.mark.parametrize("value", INVALID)
@pytest.mark.parametrize("key", ["input_tokens", "output_tokens"])
def test_openai_required_counts_must_be_valid(key, value):
    assert openai.parse_usage(openai_usage(**{key: value})) is None


@pytest.mark.parametrize("value", [v for v in INVALID if v is not None])
@pytest.mark.parametrize(
    ("details", "key"),
    [
        ("input_tokens_details", "cached_tokens"),
        ("input_tokens_details", "cache_write_tokens"),
        ("output_tokens_details", "reasoning_tokens"),
    ],
)
def test_openai_detail_counts_must_be_valid_when_present(details, key, value):
    usage = openai_usage()
    usage[details] = {**usage[details], key: value}
    assert openai.parse_usage(usage) is None


@pytest.mark.parametrize("value", [v for v in INVALID if v is not None])
@pytest.mark.parametrize("key", ["ttl_30m_tokens", "ttl_12h_tokens"])
def test_openai_cache_write_ttl_counts_must_be_valid_when_present(key, value):
    usage = openai_usage()
    ttl = {"ttl_30m_tokens": 0, "ttl_12h_tokens": 0, key: value}
    usage["input_tokens_details"] = {
        **usage["input_tokens_details"],
        "cache_write_tokens_details": ttl,
    }
    assert openai.parse_usage(usage) is None


@pytest.mark.parametrize("details", ["input_tokens_details", "output_tokens_details"])
def test_openai_details_that_are_not_objects_make_the_usage_unknown(details):
    assert openai.parse_usage(openai_usage(**{details: "malformed"})) is None
    assert openai.parse_usage(openai_usage(**{details: [1]})) is None


def test_openai_counts_at_the_limit_and_absent_details_are_kept():
    usage = openai.parse_usage({"input_tokens": LARGEST, "output_tokens": 0})
    assert usage is not None
    assert (usage.input_tokens, usage.output_tokens, usage.cached_input_tokens) == (LARGEST, 0, 0)


@pytest.mark.parametrize("value", INVALID)
@pytest.mark.parametrize("key", ["total_input_tokens", "total_output_tokens"])
def test_google_required_counts_must_be_valid(key, value):
    raw = {"total_input_tokens": 10, "total_output_tokens": 5, key: value}
    assert google.parse_usage(raw) is None


@pytest.mark.parametrize("value", [v for v in INVALID if v is not None])
@pytest.mark.parametrize(
    "key", ["total_cached_tokens", "total_thought_tokens", "total_tool_use_tokens"]
)
def test_google_optional_counts_must_be_valid_when_present(key, value):
    raw = {"total_input_tokens": 10, "total_output_tokens": 5, key: value}
    assert google.parse_usage(raw) is None


def test_google_counts_at_the_limit_and_absent_optional_counts_are_kept():
    usage = google.parse_usage({"total_input_tokens": LARGEST, "total_output_tokens": 0})
    assert usage is not None
    assert (usage.input_tokens, usage.thinking_tokens) == (LARGEST, 0)


def test_google_status_with_an_invalid_count_is_uncounted():
    data = {**fixture("google/get_completed.json")}
    data["usage"] = {**data["usage"], "total_output_tokens": -5}
    status = google.parse_interaction(data)
    assert (status.usage, status.usage_basis) == (None, USAGE_UNCOUNTED)


# A completed create through POST /jobs


def vendor(output_tokens) -> dict[str, OpenAIProvider]:
    """OpenAI answering the create with a completed response whose output count is given."""
    answer = {
        **fixture("openai/get_completed.json"),
        "id": "resp_malformed_usage",
        "service_tier": "default",
        "usage": openai_usage(output_tokens=output_tokens),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answer)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return {
        "openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=OPENAI_BASE, client=client)
    }


@pytest.mark.parametrize("output_tokens", [TOO_LARGE, LARGEST + 1, -10_000])
async def test_a_completed_create_with_an_invalid_count_keeps_the_turn(
    make_settings, clock, output_tokens
):
    settings = make_settings(BROKER_FAKE_ENABLED="false")
    async with running(settings, providers=vendor(output_tokens), clock=clock) as (client, _app):
        body = {"provider": "openai", "model": "gpt-6-luna", "tier": "2h", "input": "x"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    (turn,) = view["turns"]
    # The vendor accepted and finished the turn: its id and outcome are kept.
    assert turn["vendor_id"] == "resp_malformed_usage"
    assert (view["state"], turn["state"]) == ("completed", "completed")
    # The counts are unknown: no usage, no money, never confirmed.
    assert turn["usage"] is None
    assert (turn["usage_basis"], turn["billing"]) == (USAGE_UNCOUNTED, UNCONFIRMED)
    assert turn["cost"]["tier_cost_usd"] is None
    assert report["totals"] == []
    (row,) = report["unconfirmed"]
    assert (row["unconfirmed_turns"], row["unknown_amount_turns"]) == (1, 1)
    assert row["partial_estimate_requested_tier_usd"] == "0.000000"
