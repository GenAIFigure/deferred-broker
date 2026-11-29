"""Tool declarations that carry credentials are refused and redacted (finding F1)."""

import copy

import pytest

from deferred_broker.tool_policy import check_tools, credential_paths, redact_tool_credentials

SECRET_VALUE = "sk-live-SENTINEL-0123456789"

OPENAI_MCP = {
    "type": "mcp",
    "server_label": "deepwiki",
    "server_url": "https://mcp.example.com/sse",
    "require_approval": "never",
    "allowed_tools": ["ask_question"],
}
GOOGLE_MCP = {
    "type": "mcp_server",
    "name": "weather",
    "url": "https://mcp.example.com/mcp",
}
FUNCTION = {
    "type": "function",
    "name": "login",
    "description": "Log in with a token or a password and return a session token.",
    "parameters": {
        "type": "object",
        "properties": {
            "token": {"type": "string"},
            "password": {"type": "string"},
            "api_key": {"type": "string"},
            "headers": {"type": "object"},
            "authorization": {"type": "string", "description": "Bearer abcdefghijkl"},
        },
        "required": ["token"],
    },
    "strict": True,
}


@pytest.mark.parametrize(
    ("tool", "path"),
    [
        ({**OPENAI_MCP, "authorization": SECRET_VALUE}, "tools[0].authorization"),
        ({**OPENAI_MCP, "headers": {"X-Api-Key": SECRET_VALUE}}, "tools[0].headers"),
        ({**GOOGLE_MCP, "headers": {"Authorization": SECRET_VALUE}}, "tools[0].headers"),
        ({**OPENAI_MCP, "Authorization": SECRET_VALUE}, "tools[0].Authorization"),
        ({**OPENAI_MCP, "API-Key": SECRET_VALUE}, "tools[0]['API-Key']"),
        ({**OPENAI_MCP, "clientSecret": SECRET_VALUE}, "tools[0].clientSecret"),
        ({**OPENAI_MCP, "x_access_token": SECRET_VALUE}, "tools[0].x_access_token"),
        ({**OPENAI_MCP, "bearer": SECRET_VALUE}, "tools[0].bearer"),
        ({**OPENAI_MCP, "password": SECRET_VALUE}, "tools[0].password"),
        ({**OPENAI_MCP, "token": SECRET_VALUE}, "tools[0].token"),
        ({**OPENAI_MCP, "secret": SECRET_VALUE}, "tools[0].secret"),
        (
            {**OPENAI_MCP, "server_url": f"https://user:{SECRET_VALUE}@mcp.example.com/sse"},
            "tools[0].server_url",
        ),
        (
            {**OPENAI_MCP, "server_url": f"https://mcp.example.com/sse?api_key={SECRET_VALUE}"},
            "tools[0].server_url",
        ),
        (
            {**GOOGLE_MCP, "url": f"https://mcp.example.com/mcp?code={SECRET_VALUE}"},
            "tools[0].url",
        ),
        (
            {**GOOGLE_MCP, "url": f"https://mcp.example.com/mcp#access_token={SECRET_VALUE}"},
            "tools[0].url",
        ),
        # Malformed, so it cannot be parsed: refused when it could hold userinfo.
        ({**GOOGLE_MCP, "url": f"https://u:{SECRET_VALUE}@[::1"}, "tools[0].url"),
        (
            {"type": "custom_x", "config": {"auth": {"user": "a", "pass": SECRET_VALUE}}},
            "tools[0].config.auth",
        ),
        (
            {"type": "custom_x", "options": [{"note": f"Bearer {SECRET_VALUE}"}]},
            "tools[0].options[0].note",
        ),
    ],
)
def test_credential_fields_are_found_by_path(tool, path):
    assert credential_paths([tool]) == [path]
    message = check_tools([tool])
    assert message is not None and path in message
    assert SECRET_VALUE not in message


def test_schema_fields_and_descriptions_are_not_inspected():
    tools = [
        FUNCTION,
        {"type": "function", "name": "f", "input_schema": FUNCTION["parameters"]},
        {"type": "function", "name": "g", "response_schema": FUNCTION["parameters"]},
        {"type": "custom", "name": "sql", "format": {"type": "grammar", "syntax": "lark"}},
        OPENAI_MCP,
        GOOGLE_MCP,
        {"type": "file_search", "vector_store_ids": ["vs_1"], "max_num_results": 5},
        {"type": "web_search", "search_context_size": "low"},
        {"function_declarations": [{"name": "h", "parameters": FUNCTION["parameters"]}]},
    ]
    assert credential_paths(tools) == []
    assert check_tools(tools) is None


def test_empty_credential_fields_are_allowed():
    tool = {**OPENAI_MCP, "headers": {}, "authorization": None}
    assert check_tools([tool]) is None


def test_every_offending_tool_is_reported_and_the_list_is_capped():
    tools = [{**OPENAI_MCP, "authorization": SECRET_VALUE} for _ in range(7)]
    message = check_tools(tools)
    assert message is not None
    assert "tools[0].authorization" in message and "tools[4].authorization" in message
    assert "tools[5]" not in message and "and 2 more" in message


def test_nothing_returns_none():
    assert check_tools(None) is None
    assert check_tools([]) is None
    assert redact_tool_credentials(None) is None


def test_redaction_removes_and_scrubs_without_touching_the_input():
    stored = [
        {
            **OPENAI_MCP,
            "server_url": f"https://u:{SECRET_VALUE}@mcp.example.com/sse?api_key={SECRET_VALUE}&v=2",
            "authorization": SECRET_VALUE,
            "headers": {"X-Api-Key": SECRET_VALUE},
        },
        {**GOOGLE_MCP, "options": [f"Bearer {SECRET_VALUE}"]},
        FUNCTION,
    ]
    original = copy.deepcopy(stored)
    redacted = redact_tool_credentials(stored)
    assert stored == original
    assert redacted is not None
    assert SECRET_VALUE not in repr(redacted)
    assert "authorization" not in redacted[0] and "headers" not in redacted[0]
    assert redacted[0]["server_url"] == "https://mcp.example.com/sse?api_key=REDACTED&v=2"
    assert redacted[0]["server_label"] == "deepwiki"
    assert redacted[1]["options"] == ["REDACTED"]
    # The function schema is kept as declared, including its "token" property.
    assert redacted[2] == FUNCTION
    assert credential_paths(redacted) == []


def test_redaction_is_idempotent():
    stored = [{**OPENAI_MCP, "authorization": SECRET_VALUE}]
    once = redact_tool_credentials(stored)
    assert redact_tool_credentials(once) == once


def test_deep_nesting_does_not_exhaust_the_stack():
    node: dict = {"leaf": "x"}
    for _ in range(5000):
        node = {"wrap": node}
    assert check_tools([{"type": "x", "config": node}]) is None
