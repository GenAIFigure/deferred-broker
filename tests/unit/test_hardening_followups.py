"""Webhook URL separators, tool credential carriers, schema key spellings, undiscounted
tiers in the ledger, startup error text, the submit DNS timeout and the image admission
limit."""

from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path

import pytest
from conftest import TOKEN
from pydantic import ValidationError

from deferred_broker.config import Settings, shown_prefix, url_match_key
from deferred_broker.pricing import (
    CONFIRMED,
    UNBILLED,
    UNCONFIRMED,
    USAGE_FINAL,
    USAGE_INTERIM,
    USAGE_UNBILLED,
    PriceTable,
    billing_class,
)
from deferred_broker.ssrf import (
    ResolveBusy,
    ResolveTimeout,
    SubmitResolver,
    WebhookURLError,
    check_shape,
)
from deferred_broker.tool_policy import (
    REDACTED,
    check_tools,
    credential_paths,
    redact_tool_credentials,
)

ROOT = Path(__file__).resolve().parents[2]
KEY_A = "whsec_" + base64.b64encode(b"webhook-endpoint-a-0123456789abc").decode()
SECRET = "SENTINEL-value-0123456789"
MCP = {"type": "mcp", "server_label": "wiki", "server_url": "https://mcp.example.com/sse"}


def settings(**env: str) -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})


# An encoded or literal separator never matches, and is refused


SEPARATOR_URLS = [
    "https://hooks.example.com/a/..%2Fb",
    "https://hooks.example.com/a/x%2F..%2F..%2Fb",
    "https://hooks.example.com/a/..%2fb",
    "https://hooks.example.com/a/..%5Cb",
    "https://hooks.example.com/a/..%5cb",
    "https://hooks.example.com/a/..\\b",
]


@pytest.mark.parametrize("url", SEPARATOR_URLS)
def test_a_url_with_an_encoded_or_literal_separator_matches_no_endpoint(url):
    assert url_match_key(url) is None


@pytest.mark.parametrize("url", SEPARATOR_URLS)
def test_a_url_with_an_encoded_or_literal_separator_is_refused(url):
    with pytest.raises(WebhookURLError, match="backslash"):
        check_shape(url, settings())


def test_an_encoded_slash_in_the_query_is_still_accepted():
    url = "https://hooks.example.com/a?next=%2Fb%5Cc"
    check_shape(url, settings())
    assert url_match_key(url) == ("https", "hooks.example.com", 443, ("a",))


@pytest.mark.parametrize(
    "prefix", ["https://hooks.example.com/a%2Fb", "https://hooks.example.com/a%5Cb"]
)
def test_a_prefix_with_an_encoded_separator_is_refused_at_startup(prefix):
    with pytest.raises(ValidationError, match="encoded slash or backslash"):
        settings(BROKER_WEBHOOK_ENDPOINTS=json.dumps({prefix: KEY_A}))


def test_a_prefix_with_a_backslash_is_refused_at_startup():
    endpoints = json.dumps({"https://hooks.example.com/a\\b": KEY_A})
    with pytest.raises(ValidationError, match="must not contain a backslash"):
        settings(BROKER_WEBHOOK_ENDPOINTS=endpoints)


# A refused prefix is quoted without userinfo, query or fragment


def test_a_refused_prefix_is_quoted_without_userinfo_or_query():
    prefix = f"https://user:{SECRET}@hooks.example.com:8443/a?token={SECRET}#{SECRET}"
    with pytest.raises(ValidationError) as caught:
        settings(BROKER_WEBHOOK_ENDPOINTS=json.dumps({prefix: KEY_A}))
    text = str(caught.value)
    assert SECRET not in text
    assert "'https://hooks.example.com:8443/a' is refused" in text


def test_shown_prefix_keeps_scheme_host_port_and_path_only():
    assert shown_prefix("https://u:p@h.example:8443/a/b?q=1#f") == "'https://h.example:8443/a/b'"
    assert shown_prefix("https://h.example/a") == "'https://h.example/a'"
    # Never fails, also on a value that does not parse as a URL.
    assert shown_prefix("not a url?token=x") == "'not a url'"
    assert len(shown_prefix("https://h.example/" + "a" * 1000)) == 202


# More credential carriers in tool declarations


@pytest.mark.parametrize(
    ("tool", "path"),
    [
        ({**MCP, "key": SECRET}, "tools[0].key"),
        ({**MCP, "server_url": f"https://m.example/sse?X-Goog-Signature={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?x-goog-credential={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?X-Amz-Signature={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?x-amz-credential={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?jwt={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?access_token={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?apikey={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?code={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?sv=1&sig={SECRET}"}, None),
        ({**MCP, "server_url": f"https://m.example/sse?request-signature={SECRET}"}, None),
    ],
)
def test_signed_url_parameters_and_a_plain_key_field_are_credentials(tool, path):
    assert credential_paths([tool]) == [path or "tools[0].server_url"]


def test_urls_under_any_key_and_in_lists_are_checked():
    tools = [
        {
            "type": "mcp",
            "server_urls": ["https://m.example/ok", f"https://m.example?token={SECRET}"],
        },
        {"type": "mcp", "server": f"https://m.example/sse?sig={SECRET}"},
        {"type": "mcp", "mirrors": [{"address": f"https://u:{SECRET}@m.example/sse"}]},
        {"type": "mcp", "nested": [[f"wss://m.example/ws?jwt={SECRET}"]]},
    ]
    assert credential_paths(tools) == [
        "tools[0].server_urls[1]",
        "tools[1].server",
        "tools[2].mirrors[0].address",
        "tools[3].nested[0][0]",
    ]
    message = check_tools(tools)
    assert message is not None and SECRET not in message
    redacted = redact_tool_credentials(tools)
    assert SECRET not in json.dumps(redacted)
    assert redacted[0]["server_urls"] == [
        "https://m.example/ok",
        f"https://m.example?token={REDACTED}",
    ]
    assert redacted[2]["mirrors"][0]["address"] == "https://m.example/sse"


def test_prose_and_plain_urls_are_not_credentials():
    tools = [
        {
            "type": "function",
            "name": "lookup",
            # Prose that mentions a URL with a query is not a URL value.
            "description": "Reads https://docs.example.com/page?code=1 for the user",
            "parameters": {"type": "object", "properties": {}},
        },
        {**MCP, "allowed_tools": ["get_token"], "links": ["https://m.example/docs?page=2"]},
    ]
    assert credential_paths(tools) == []


def test_a_file_search_filter_key_is_not_a_credential():
    tool = {
        "type": "file_search",
        "vector_store_ids": ["vs_1"],
        "filters": {
            "type": "and",
            "filters": [
                {"type": "eq", "key": "region", "value": "eu"},
                {"type": "in", "key": "team", "value": ["a", "b"]},
            ],
        },
    }
    assert credential_paths([tool]) == []
    assert redact_tool_credentials([tool]) == [tool]
    # Without the filter shape, a field named key is a credential.
    assert credential_paths([{"type": "x", "key": "region"}]) == ["tools[0].key"]


def test_a_short_opaque_path_segment_is_not_treated_as_a_credential():
    # Under 32 characters and without a known credential format, a path segment looks
    # like an ordinary id, so it is accepted. Longer opaque segments and known formats
    # are refused (tests/unit/test_tool_url_credentials.py).
    assert credential_paths([{**MCP, "server_url": f"https://m.example/{SECRET}/sse"}]) == []


# Schema keys match in any spelling


@pytest.mark.parametrize(
    "schema_key",
    [
        "parametersJsonSchema",
        "responseJsonSchema",
        "inputSchema",
        "outputSchema",
        "responseSchema",
        "jsonSchema",
        "parameters_json_schema",
        "Parameters",
    ],
)
def test_camel_case_schema_keys_are_skipped(schema_key):
    schema = {
        "type": "object",
        "properties": {"password": {"type": "string"}, "token": {"type": "string"}},
    }
    tool = {"function_declarations": [{"name": "login", schema_key: schema}]}
    assert credential_paths([tool]) == []
    assert redact_tool_credentials([tool]) == [tool]


def test_a_credential_beside_a_camel_case_schema_is_still_found():
    tool = {"name": "f", "inputSchema": {"type": "object"}, "apiKey": SECRET}
    assert credential_paths([tool]) == ["tools[0].apiKey"]


# Undiscounted tiers are confirmed from final usage


def test_undiscounted_tiers_are_confirmed_without_a_vendor_tier_match():
    assert billing_class("google", "standard", USAGE_FINAL, None, discounted=False) == CONFIRMED
    # A named tier that differs from the priced one is never confirmed; Google Standard
    # has no documented value, so any named tier differs.
    for vendor_tier in ("standard", "default", "priority", "deferred"):
        assert (
            billing_class("google", "standard", USAGE_FINAL, vendor_tier, discounted=False)
            == UNCONFIRMED
        )
    assert billing_class("google", "standard", USAGE_INTERIM, None, discounted=False) == UNCONFIRMED
    assert billing_class("google", "standard", USAGE_UNBILLED, None, discounted=False) == UNBILLED
    # A discounted tier keeps the strict match.
    assert billing_class("openai", "2h", USAGE_FINAL, "flex", discounted=True) == UNCONFIRMED
    assert billing_class("openai", "2h", USAGE_FINAL, "default", discounted=True) == CONFIRMED


def test_the_price_table_names_the_undiscounted_tiers():
    prices = PriceTable.load_default()
    undiscounted = sorted(
        f"{provider}/{tier}"
        for provider, tier in prices.tiers
        if not prices.discounted(provider, tier)
    )
    assert undiscounted == ["fake/soonest", "fake/standard", "google/standard", "openai/soonest"]
    # A tier the table does not list keeps the strict check.
    assert prices.discounted("openai", "nonexistent")


# A submit-time DNS timeout is transient


async def test_a_lookup_timeout_is_its_own_transient_error():
    async def slow(host, port):
        await asyncio.sleep(3600)
        return []

    bounded = SubmitResolver(slow, timeout=0.05, concurrency=4)
    with pytest.raises(ResolveTimeout, match="retry later") as caught:
        await asyncio.wait_for(bounded("slow.example", 443), timeout=5)
    assert isinstance(caught.value, WebhookURLError)
    assert not isinstance(caught.value, ResolveBusy)


# The image bounds requests in progress


def test_the_image_command_sets_an_admission_limit_and_keep_alive():
    lines = (ROOT / "Dockerfile").read_text().splitlines()
    (cmd,) = [line for line in lines if line.startswith("CMD [")]
    args = json.loads(cmd[len("CMD ") :])
    assert args[0] == "uvicorn"
    assert args[args.index("--limit-concurrency") + 1] == "256"
    assert args[args.index("--timeout-keep-alive") + 1] == "5"
    # compose.yaml runs the image command as it is.
    compose = (ROOT / "compose.yaml").read_text()
    assert "command:" not in compose and "entrypoint:" not in compose


@pytest.mark.parametrize(
    "name", ["subscription_key", "Ocp-Apim-Subscription-Key", "aws_access_key", "accessKey"]
)
def test_access_and_subscription_keys_are_credentials(name: str) -> None:
    tool = {"type": "mcp", "server_label": "x", "server_url": "https://mcp.example.com/"}
    tool[name] = "value-123456"
    assert credential_paths([tool]) != []
