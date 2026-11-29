"""Token counts that contradict each other never become confirmed money.

Cached and cache-write counts are parts of the input count, the TTL breakdown is a
split of the cache-write count, and OpenAI reasoning tokens are part of the output
count. Parts that add up to more than their total, or a breakdown that disagrees with
the total it splits, make the usage unknown (``uncounted``, unconfirmed). An empty
TTL breakdown says nothing, so the documented fallback for a missing one applies.
"""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.pricing import (
    UNCONFIRMED,
    USAGE_FINAL,
    USAGE_UNCOUNTED,
    PriceTable,
    charge,
)
from deferred_broker.providers import google, openai
from deferred_broker.providers.base import Usage
from deferred_broker.providers.openai import OpenAIProvider

OPENAI_BASE = "https://openai.test/v1"
WRITES_ONLY = {
    "input_tokens": 100_000,
    "output_tokens": 0,
    "input_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 100_000},
}


def with_ttl(ttl: dict) -> dict:
    details = {**WRITES_ONLY["input_tokens_details"], "cache_write_tokens_details": ttl}
    return {**WRITES_ONLY, "input_tokens_details": details}


# OpenAI


def test_an_empty_ttl_breakdown_uses_the_fallback_for_a_missing_one():
    without = openai.parse_usage(WRITES_ONLY)
    empty = openai.parse_usage(with_ttl({}))
    assert without is not None and empty == without
    assert (empty.cache_write_30m_tokens, empty.cache_write_12h_tokens) == (100_000, 0)


def test_a_ttl_breakdown_that_matches_its_total_is_kept():
    usage = openai.parse_usage(with_ttl({"ttl_30m_tokens": 60_000, "ttl_12h_tokens": 40_000}))
    assert usage is not None
    assert (usage.cache_write_30m_tokens, usage.cache_write_12h_tokens) == (60_000, 40_000)
    one_key = openai.parse_usage(with_ttl({"ttl_12h_tokens": 100_000}))
    assert one_key is not None and one_key.cache_write_12h_tokens == 100_000


@pytest.mark.parametrize(
    "ttl",
    [
        {"ttl_30m_tokens": 0, "ttl_12h_tokens": 0},
        {"ttl_30m_tokens": 60_000, "ttl_12h_tokens": 60_000},
        {"ttl_30m_tokens": 10},
    ],
)
def test_a_ttl_breakdown_that_disagrees_with_its_total_makes_the_usage_unknown(ttl):
    assert openai.parse_usage(with_ttl(ttl)) is None


def test_a_ttl_breakdown_without_its_total_gives_the_total():
    usage = openai.parse_usage(
        {
            "input_tokens": 100_000,
            "output_tokens": 0,
            "input_tokens_details": {
                "cache_write_tokens_details": {"ttl_30m_tokens": 30_000, "ttl_12h_tokens": 20_000}
            },
        }
    )
    assert usage is not None
    assert (usage.cache_write_30m_tokens, usage.cache_write_12h_tokens) == (30_000, 20_000)


@pytest.mark.parametrize(("cached", "writes"), [(100_001, 0), (0, 100_001), (60_000, 50_000)])
def test_input_parts_above_the_input_total_make_the_usage_unknown(cached, writes):
    raw = {
        **WRITES_ONLY,
        "input_tokens_details": {"cached_tokens": cached, "cache_write_tokens": writes},
    }
    assert openai.parse_usage(raw) is None


def test_reasoning_above_the_output_total_makes_the_usage_unknown():
    raw = {
        "input_tokens": 10,
        "output_tokens": 5,
        "output_tokens_details": {"reasoning_tokens": 6},
    }
    assert openai.parse_usage(raw) is None
    raw["output_tokens_details"]["reasoning_tokens"] = 5
    assert openai.parse_usage(raw) is not None


# Google


def test_google_cached_tokens_above_the_input_total_make_the_usage_unknown():
    raw = {"total_input_tokens": 100, "total_output_tokens": 5, "total_cached_tokens": 101}
    assert google.parse_usage(raw) is None
    raw["total_cached_tokens"] = 100
    assert google.parse_usage(raw) is not None


# Pricing, for usage that reaches it from elsewhere


def test_charge_never_confirms_contradictory_usage():
    prices = PriceTable.load_default()
    usage = Usage(input_tokens=100, cached_input_tokens=80, cache_write_30m_tokens=80)
    charged = charge(prices, "openai", "gpt-6-luna", "2h", usage, USAGE_FINAL, "default", 0.0)
    assert charged.billing == UNCONFIRMED
    assert (charged.cost.standard_usd, charged.cost.tier_usd) == (None, None)


# Through POST /jobs: the reported case


def vendor(usage: dict) -> dict[str, OpenAIProvider]:
    answer = {
        **fixture("openai/get_completed.json"),
        "id": "resp_contradictory",
        "service_tier": "default",
        "usage": usage,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answer)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return {
        "openai": OpenAIProvider(SecretStr("sk-test-abcdefgh"), base_url=OPENAI_BASE, client=client)
    }


async def finished(make_settings, clock, usage: dict, db: Path) -> tuple[dict, dict]:
    settings = make_settings(BROKER_FAKE_ENABLED="false", BROKER_DB_PATH=str(db))
    async with running(settings, providers=vendor(usage), clock=clock) as (client, _app):
        body = {"provider": "openai", "model": "gpt-6-luna", "tier": "2h", "input": "x"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        view = (await client.get(f"/jobs/{response.json()['id']}", headers=AUTH)).json()
        report = (await client.get("/savings", headers=AUTH)).json()
    return view["turns"][0], report


async def test_an_empty_ttl_breakdown_does_not_change_the_confirmed_cost(
    make_settings, clock, tmp_path
):
    plain, plain_report = await finished(make_settings, clock, WRITES_ONLY, tmp_path / "a.db")
    empty, empty_report = await finished(make_settings, clock, with_ttl({}), tmp_path / "b.db")
    assert plain["billing"] == "confirmed"
    assert empty["cost"] == plain["cost"]
    assert empty_report["totals"] == plain_report["totals"]


async def test_a_contradictory_breakdown_is_unconfirmed_and_not_savings(
    make_settings, clock, tmp_path
):
    usage = with_ttl({"ttl_30m_tokens": 0})
    turn, report = await finished(make_settings, clock, usage, tmp_path / "c.db")
    assert turn["vendor_id"] == "resp_contradictory"
    assert (turn["usage_basis"], turn["billing"]) == (USAGE_UNCOUNTED, UNCONFIRMED)
    assert turn["cost"]["savings_usd"] is None
    assert report["totals"] == []
