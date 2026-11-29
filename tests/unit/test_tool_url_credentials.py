"""Credentials embedded in a tool URL's path (or under an unremarkable query name) are
refused at submit, removed from job detail and scrubbed from stored rows, while
ordinary paths (versions, UUIDs, dates, slugs) stay accepted."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from conftest import AUTH, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.store import MIGRATIONS, Store
from deferred_broker.tool_policy import (
    REDACTED,
    check_tools,
    credential_paths,
    redact_tool_credentials,
    secret_like,
)

# Shapes of real credentials with made-up values (none is a live key).
OPENAI_KEY = "sk-live-" + "Qx7Rt2Lm9Vb4Nc8Kd1Fh6Gj3Ws5Ye0ZaPo"
PROJECT_KEY = "sk-proj-" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8S9t0"
JWT = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
    ".eyJzdWIiOiJ1c2VyLTQyIiwiaWF0IjoxNzAwMDAwMDAwfQ"
    ".Wb7t2Kx9QpLm4Vn8Rc1Df6Gh3Js5Ak0YuEo"
)
GITHUB = "ghp_" + "R4nd0mL00k1ngT0k3nV4lu3F0rT3st1ng12"
SLACK = "xoxb-" + "123456789012-1234567890123-AbCdEfGhIjKlMnOpQrStUvWx"
AWS = "AKIA" + "IOSFODNN7EXAMPLE"
GOOGLE = "AIza" + "SyA1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q"
OPAQUE = "Zq8rLm2Vb7Nc4Kd9Fh1Gj6Ws3Ye5Ta0PoXuIi"  # 37 characters, base62
OPAQUE_URLSAFE = "k2_Xr9-Lm4Vb8Nc1Kd6Fh3Gj0Ws5Ye7TaPoQu-Zi"
HEX_TOKEN = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b"  # 40 hex characters
LOWER_ALNUM = "k3x9m2p7q1w8e4r6t0y5u3i9o2a7s1d4"  # 32 characters, base36
SECRETS = [
    OPENAI_KEY,
    PROJECT_KEY,
    JWT,
    GITHUB,
    SLACK,
    AWS,
    GOOGLE,
    OPAQUE,
    OPAQUE_URLSAFE,
    HEX_TOKEN,
    LOWER_ALNUM,
]


def mcp(url: str) -> dict[str, str]:
    return {"type": "mcp", "server_label": "wiki", "server_url": url}


@pytest.mark.parametrize(
    "url",
    [
        f"https://mcp.example.com/{OPENAI_KEY}/sse",
        f"https://mcp.example.com/v1/{PROJECT_KEY}",
        f"https://mcp.example.com/mcp/{JWT}/sse",
        f"https://mcp.example.com/u/{GITHUB}",
        f"https://mcp.example.com/{SLACK}/events",
        f"https://mcp.example.com/aws/{AWS}/sse",
        f"https://mcp.example.com/g/{GOOGLE}",
        f"https://actions.example.com/mcp/{OPAQUE}/sse",
        f"https://actions.example.com/mcp/{OPAQUE_URLSAFE}/sse",
        # As a whole path segment 40 hex digits are a commit hash (accepted); as a
        # value under an unremarkable name they are refused.
        f"https://actions.example.com/mcp/sse?s={HEX_TOKEN}",
        f"https://actions.example.com/mcp/{LOWER_ALNUM}/sse",
        # Percent-encoded, inside a longer segment, after a separator.
        f"https://mcp.example.com/{OPENAI_KEY.replace('-', '%2D')}/sse",
        f"https://mcp.example.com/key:{OPAQUE}/sse",
        f"https://mcp.example.com/token={JWT}",
        # A credential value under a query or fragment name that says nothing.
        f"https://mcp.example.com/sse?session={OPENAI_KEY}",
        f"https://mcp.example.com/sse?s={OPAQUE}",
        f"https://mcp.example.com/sse#{JWT}",
    ],
)
def test_a_credential_in_the_url_is_refused_by_path_without_the_value(url):
    assert credential_paths([mcp(url)]) == ["tools[0].server_url"]
    message = check_tools([mcp(url)])
    assert message is not None and "tools[0].server_url" in message
    for secret in SECRETS:
        assert secret not in message


@pytest.mark.parametrize(
    "url",
    [
        "https://mcp.example.com/v1/sse",
        "https://mcp.example.com/sse",
        "https://mcp.example.com/mcp",
        "https://mcp.example.com/mcp/servers/my-server",
        "https://mcp.example.com/servers/0f8fad5b-d9cb-469f-a165-70867728950e/sse",
        "https://mcp.example.com/servers/0F8FAD5B-D9CB-469F-A165-70867728950E/sse",
        "https://mcp.example.com/w/workspace-0f8fad5b-d9cb-469f-a165-70867728950e/mcp",
        "https://mcp.example.com/archive/2026-11-29/sse",
        "https://mcp.example.com/snapshots/2026-11-29T10:15:30.123456Z",
        "https://mcp.example.com/snapshot/2026-11-29T10-15-30Z-snapshot-of-the-index",
        "https://mcp.example.com/my-very-long-server-name-for-production-2024/sse",
        "https://mcp.example.com/release-2024-11-29-build-17-final-candidate",
        "https://mcp.example.com/customer-support-knowledge-base-v2-eu-west-1/mcp",
        "https://mcp.example.com/projects/123456789012/locations/europe-west4/mcp",
        "https://mcp.example.com/my_tool_server_for_the_team_number_42_v3",
        "https://mcp.example.com/index.v2.2026-11-29.production.read-only.json",
        "https://mcp.example.com/MyCompanyInternalKnowledgeBaseServer/mcp",
        "https://mcp.example.com/sk-learn-tools/mcp",
        "https://mcp.example.com/task-runner/sse",
        "https://server.example.com/@acme/github-mcp-server/mcp",
        "https://mcp.example.com/sse?version=2024-11-05&region=eu",
        "https://mcp.example.com/sse?id=0f8fad5b-d9cb-469f-a165-70867728950e",
        "https://mcp.example.com/sse#section-2",
    ],
)
def test_ordinary_urls_stay_accepted(url):
    assert credential_paths([mcp(url)]) == []
    assert check_tools([mcp(url)]) is None
    assert redact_tool_credentials([mcp(url)]) == [mcp(url)]


@pytest.mark.parametrize(
    "value",
    [OPENAI_KEY, JWT, GITHUB, SLACK, AWS, GOOGLE, f"use {GITHUB} to connect"],
)
def test_a_known_credential_shape_is_refused_under_any_field_name(value):
    tool = {"type": "mcp", "server_label": value, "server_url": "https://mcp.example.com/sse"}
    assert credential_paths([tool]) == ["tools[0].server_label"]
    redacted = redact_tool_credentials([tool])
    assert redacted is not None and value not in json.dumps(redacted)
    assert credential_paths(redacted) == []


def test_opaque_strings_outside_urls_are_not_refused():
    # Only URLs get the length and character-mix rule: elsewhere a long id is ordinary.
    tool = {"type": "file_search", "vector_store_ids": [OPAQUE, HEX_TOKEN]}
    assert credential_paths([tool]) == []


def test_function_schemas_are_still_not_inspected():
    tool = {
        "type": "function",
        "name": "f",
        "parameters": {"type": "object", "description": f"example {GITHUB}"},
    }
    assert credential_paths([tool]) == []


def test_redaction_replaces_only_the_credential_segment():
    stored = [
        mcp(f"https://mcp.example.com/v1/{OPENAI_KEY}/sse?session={OPAQUE}&version=2"),
        {"type": "mcp_server", "name": "w", "url": f"https://m.example.com/{JWT}/mcp#x=1"},
    ]
    redacted = redact_tool_credentials(stored)
    assert redacted is not None
    assert redacted[0]["server_url"] == (
        f"https://mcp.example.com/v1/{REDACTED}/sse?session={REDACTED}&version=2"
    )
    assert redacted[1]["url"] == f"https://m.example.com/{REDACTED}/mcp#x=1"
    assert credential_paths(redacted) == []
    assert redact_tool_credentials(redacted) == redacted
    for secret in SECRETS:
        assert secret not in json.dumps(redacted)


@pytest.mark.parametrize(
    ("segment", "expected"),
    [
        (OPAQUE, True),
        (HEX_TOKEN, True),
        ("0f8fad5b-d9cb-469f-a165-70867728950e", False),
        ("a" * 40, False),
        ("1234567890" * 4, False),
        ("short1A", False),
    ],
)
def test_secret_like_segments(segment, expected):
    assert secret_like(segment, opaque=True) is expected


async def test_submit_refuses_a_url_path_credential_and_stores_nothing(make_settings, clock):
    body = {
        "provider": "fake",
        "model": "fake-ok",
        "input": "hi",
        "tier": "soonest",
        "tools": [mcp(f"https://mcp.example.com/{OPENAI_KEY}/sse")],
    }
    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422, response.text
        assert "tools[0].server_url" in response.text
        assert OPENAI_KEY not in response.text
        count = app.state.store._conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        assert count == 0


def _store_at(path: str, version: int) -> None:
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for number, script in enumerate(MIGRATIONS[:version], start=1):
        conn.execute("BEGIN")
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (number,))
        conn.execute("COMMIT")
    conn.close()


def _insert(path: str, job_id: str, tools: list, redacted: int | None) -> None:
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,"
        " deadline, worst_case_finish, turns_expected, max_output_tokens, instructions,"
        " webhook_url, metadata, decision_reason, estimate, continuation_id, last_error,"
        " idempotency_key, tools, vendor_options, tools_redacted) VALUES (?, 'fake',"
        " 'fake-ok', 'soonest', 'completed', 0, 0, NULL, 0, 2, 1, NULL, NULL, '{}', 'r',"
        " '{}', NULL, NULL, NULL, ?, NULL, ?)",
        (job_id, json.dumps(tools), redacted),
    )
    conn.commit()
    conn.close()


def _row(store: Store, job_id: str) -> tuple[list, int]:
    r = store._conn.execute(
        "SELECT tools, tools_redacted FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return json.loads(r["tools"]), r["tools_redacted"]


def test_rows_checked_before_the_path_rule_are_checked_again(make_settings):
    path = make_settings().db_path
    _store_at(path, 8)  # as an earlier 1.3 build left it: version 7 already swept
    url_secret = [mcp(f"https://mcp.example.com/{OPENAI_KEY}/sse")]
    clean = [mcp("https://mcp.example.com/v1/sse")]
    _insert(path, "job_path", url_secret, 0)  # passed the older check
    _insert(path, "job_clean", clean, 0)
    _insert(path, "job_was_redacted", clean, 1)  # credentials removed earlier
    _insert(path, "job_was_redacted_path", url_secret, 1)

    store = Store(path)
    tools, flag = _row(store, "job_path")
    assert flag == 1 and OPENAI_KEY not in json.dumps(tools)
    assert tools[0]["server_url"] == f"https://mcp.example.com/{REDACTED}/sse"
    assert _row(store, "job_clean") == (clean, 0)
    # A job redacted earlier stays redacted: its tools are not what the caller declared.
    assert _row(store, "job_was_redacted") == (clean, 1)
    tools, flag = _row(store, "job_was_redacted_path")
    assert flag == 1 and OPENAI_KEY not in json.dumps(tools)
    assert store.get_job("job_was_redacted").tools_redacted is True
    assert store.redact_stored_tools() == 0
    store.close()
    raw = b"".join(p.read_bytes() for p in (Path(path), Path(path + "-wal")) if p.exists())
    assert OPENAI_KEY.encode() not in raw


async def test_job_detail_hides_a_path_credential_stored_by_an_older_version(make_settings):
    path = make_settings().db_path
    _store_at(path, len(MIGRATIONS))
    _insert(path, "job_old", [mcp(f"https://mcp.example.com/{JWT}/sse")], 0)
    async with running(make_settings(), providers={"fake": FakeProvider(speed=1)}) as (
        client,
        _,
    ):
        view = (await client.get("/jobs/job_old", headers=AUTH)).json()
    assert JWT not in json.dumps(view)
    assert view["tools"][0]["server_url"] == f"https://mcp.example.com/{REDACTED}/sse"
