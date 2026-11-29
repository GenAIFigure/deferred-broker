"""Tool declarations stored by 1.2 are scrubbed of credentials only: clean declarations
survive at any depth, a job is marked redacted only when something was removed, and the
depth limit applies to new submissions."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from conftest import AUTH, Clock, running

import deferred_broker.store as store_module
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.store import MIGRATIONS, Store
from deferred_broker.tool_policy import (
    TOOLS_MAX_DEPTH,
    credential_paths,
    redact_tool_credentials,
)

NEEDLE = "SENTINEL-legacy-credential-0123456789abcdef"
VENDOR_ID = "fake:fake-ok:soonest:first:1800000000000:aa"
NOW = 1_800_000_000.0
CLEAN = {"type": "function", "name": "lookup", "parameters": {"type": "object"}}


def nested(depth: int, leaf: object) -> object:
    node = leaf
    for _ in range(depth):
        node = {"a": node}
    return node


def schema_six(path: Path) -> None:
    """A database at schema version 6, the last before the tool declaration sweep."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:6], start=1):
        conn.execute("BEGIN")
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
        conn.execute("COMMIT")
    conn.close()


def legacy_job(path: Path, job_id: str, tools_json: str) -> None:
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,"
        " deadline, worst_case_finish, turns_expected, max_output_tokens, instructions,"
        " webhook_url, metadata, decision_reason, estimate, continuation_id, last_error,"
        " idempotency_key, tools, vendor_options) VALUES (?, 'fake', 'fake-ok', 'soonest',"
        " 'completed', ?, ?, NULL, ?, 2, 256, NULL, NULL, '{}', 'r', '{}', NULL, NULL, NULL,"
        " ?, NULL)",
        (job_id, NOW, NOW, NOW, tools_json),
    )
    conn.execute(
        "INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, submitted_at,"
        " finished_at, updated_at, max_output_tokens) VALUES (?, 1, ?, 'completed', 0.0,"
        " ?, ?, ?, 256)",
        (job_id, VENDOR_ID, NOW, NOW + 1, NOW + 1),
    )
    conn.commit()
    conn.close()


def stored(store: Store, job_id: str) -> tuple[list, int]:
    r = store._conn.execute(
        "SELECT tools, tools_redacted FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return json.loads(r["tools"]), r["tools_redacted"]


def leaf_of(value: object) -> object:
    while isinstance(value, dict) and set(value) == {"a"}:
        value = value["a"]
    return value


@pytest.mark.parametrize("depth", [600, 5000])
def test_one_deep_declaration_no_longer_costs_the_clean_ones(tmp_path, depth):
    path = tmp_path / "broker.db"
    schema_six(path)
    deep_clean = {"type": "custom_x", "config": nested(depth, {"mode": "fast"})}
    deep_secret = {
        "type": "mcp",
        "server_label": "wiki",
        "server_url": "https://mcp.example.com/sse",
        "authorization": NEEDLE,
        # A credential at the bottom of the nesting is found as well.
        "config": nested(depth, {"api_key": NEEDLE, "mode": "fast"}),
    }
    legacy_job(path, "job_mixed", json.dumps([CLEAN, deep_clean, deep_secret]))
    legacy_job(path, "job_clean_deep", json.dumps([CLEAN, deep_clean]))

    store = Store(str(path))

    tools, flag = stored(store, "job_mixed")
    assert flag == 1
    assert tools[0] == CLEAN
    assert tools[1] == deep_clean  # clean, so kept as stored
    assert "authorization" not in tools[2] and tools[2]["server_label"] == "wiki"
    assert leaf_of(tools[2]["config"]) == {"mode": "fast"}
    assert NEEDLE not in json.dumps(tools)
    # Nothing was removed from this one, so it is not marked and may be continued.
    assert stored(store, "job_clean_deep") == ([CLEAN, deep_clean], 0)
    assert store.get_job("job_clean_deep").tools_redacted is False
    raw = b"".join(p.read_bytes() for p in (path, Path(f"{path}-wal")) if p.exists())
    assert NEEDLE.encode() not in raw
    store.close()


async def test_a_clean_deep_legacy_job_can_be_shown_and_continued(make_settings, tmp_path):
    path = tmp_path / "broker.db"
    schema_six(path)
    deep_clean = {"type": "custom_x", "config": nested(600, {"mode": "fast"})}
    legacy_job(path, "job_deep", json.dumps([CLEAN, deep_clean]))
    clock = Clock(NOW + 60)
    sent: list[object] = []

    class Recording(FakeProvider):
        async def continue_(self, previous_vendor_id, request):
            sent.append(request.tools)
            return await super().continue_(previous_vendor_id, request)

    settings = make_settings(BROKER_DB_PATH=str(path))
    async with running(
        settings, providers={"fake": Recording(speed=1, clock=clock)}, clock=clock
    ) as (client, _):
        view = await client.get("/jobs/job_deep", headers=AUTH)
        assert view.status_code == 200, view.text
        # Too deep for the response serialiser: a placeholder is shown, the rest as stored.
        shown = view.json()["tools"]
        assert shown[0] == CLEAN
        assert shown[1]["type"] == "custom_x" and "not shown" in shown[1]["omitted"]
        body = {"after_turn": 1, "input": "next"}
        accepted = await client.post("/jobs/job_deep/continue", json=body, headers=AUTH)
        assert accepted.status_code == 202, accepted.text
        # The vendor still gets the declaration as stored.
        assert sent == [(CLEAN, deep_clean)]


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


def test_an_unreadable_row_is_dropped_and_marked(tmp_path, monkeypatch):
    path = tmp_path / "broker.db"
    schema_six(path)
    legacy_job(path, "job_unreadable", json.dumps([{"marker": "unreadable"}]))
    legacy_job(path, "job_fine", json.dumps([CLEAN]))
    real = json.loads

    def loads(text, *args, **kwargs):
        # Stands in for a row nested deeper than this interpreter's JSON parser reaches.
        if isinstance(text, str) and "unreadable" in text:
            raise RecursionError("maximum recursion depth exceeded")
        return real(text, *args, **kwargs)

    monkeypatch.setattr(store_module.json, "loads", loads)
    store = Store(str(path))
    monkeypatch.setattr(store_module.json, "loads", real)
    r = store._conn.execute(
        "SELECT tools, tools_redacted FROM jobs WHERE id = 'job_unreadable'"
    ).fetchone()
    assert (r["tools"], r["tools_redacted"]) == (None, 1)
    assert stored(store, "job_fine") == ([CLEAN], 0)
    store.close()
