"""The depth limit applies to new submissions, and redaction handles any depth without
changing its input."""

from __future__ import annotations

import json

from conftest import AUTH, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.tool_policy import (
    TOOLS_MAX_DEPTH,
    credential_paths,
    redact_tool_credentials,
)

NEEDLE = "SENTINEL-deep-credential-0123456789abcdef"


def nested(depth: int, leaf: object) -> object:
    node = leaf
    for _ in range(depth):
        node = {"a": node}
    return node


def leaf_of(value: object) -> object:
    while isinstance(value, dict) and set(value) == {"a"}:
        value = value["a"]
    return value


async def test_new_submissions_keep_the_depth_limit(make_settings, clock):
    body = {
        "provider": "fake",
        "model": "fake-ok",
        "input": "hi",
        "tier": "soonest",
        "tools": [{"type": "custom_x", "config": nested(TOOLS_MAX_DEPTH, {})}],
    }
    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, _):
        response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 422
    assert f"more than {TOOLS_MAX_DEPTH} levels" in response.text


def test_redaction_handles_any_depth_without_changing_its_input():
    tools = [{"type": "x", "config": nested(9000, {"token": NEEDLE, "keep": 1})}]
    original = json.dumps(tools)
    redacted = redact_tool_credentials(tools)
    assert json.dumps(tools) == original
    assert redacted is not None
    assert leaf_of(redacted[0]["config"]) == {"keep": 1}
    assert credential_paths(redacted) == []
    assert credential_paths(tools) == ["tools[0].config" + ".a" * 9000 + ".token"]
