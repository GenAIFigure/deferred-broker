"""Schema version 7: tool credentials stored before 1.3 are removed from the database,
and a job whose tools were redacted is never continued with the placeholders."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path

from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, REDACT_BATCH, Store
from deferred_broker.tool_policy import REDACTED, credential_paths, redact_tool_credentials

NOW = 1_800_000_000.0
NEEDLE = "SENTINEL-v12-credential-0123456789abcdef"
CREDENTIAL_TOOLS = [
    {"type": "function", "name": "lookup", "parameters": {"type": "object"}},
    {
        "type": "mcp",
        "server_label": "wiki",
        "server_url": f"https://mcp.example.com/sse?api_key={NEEDLE}",
        "authorization": NEEDLE,
        "headers": {"X-Api-Key": NEEDLE},
    },
    {"type": "mcp_server", "name": "w", "url": "https://m.example", "token": f"Bearer {NEEDLE}"},
]
CLEAN_TOOLS = [
    {"type": "function", "name": "login", "parameters": {"properties": {"token": {}}}},
    # An empty credential field holds nothing: the row is left as it is.
    {"type": "mcp", "server_label": "x", "server_url": "https://mcp.example.com", "headers": {}},
]
VENDOR_ID = "fake:fake-ok:soonest:first:1800000000000:aa"


def build_v12(path: Path, jobs: list[tuple[str, list | None]], *, deep: int = 0) -> None:
    """A database at schema 6, the last before the tool declaration sweep, after a stop:
    secure_delete on, WAL mode, the latest writes still in the -wal file (the process
    exits without closing)."""
    code = textwrap.dedent(
        f"""
        import json, os, sqlite3
        from deferred_broker.store import MIGRATIONS
        conn = sqlite3.connect({str(path)!r}, isolation_level=None)
        conn.execute("PRAGMA secure_delete = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("CREATE TABLE schema_version (version INTEGER)")
        for version, script in enumerate(MIGRATIONS[:6], start=1):
            conn.execute("BEGIN")
            for statement in script.split(";"):
                if statement.strip():
                    conn.execute(statement)
            conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
            conn.execute("COMMIT")
        jobs = {jobs!r}
        deep = {deep!r}
        if deep:
            node = {{}}
            for _ in range(deep):
                node = {{"a": node}}
            jobs.append(("job_deep", [{{"type": "mcp", "x": node, "authorization": {NEEDLE!r}}}]))
            jobs.append(("job_deep_plain", [{{"type": "function", "x": node}}]))
        for job_id, tools in jobs:
            conn.execute(
                "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,"
                " deadline, worst_case_finish, turns_expected, max_output_tokens, instructions,"
                " webhook_url, metadata, decision_reason, estimate, continuation_id, last_error,"
                " idempotency_key, tools, vendor_options) VALUES (?, 'fake', 'fake-ok',"
                " 'soonest', 'queued', ?, ?, NULL, ?, 2, 256, NULL, NULL, '{{}}', 'r', '{{}}',"
                " NULL, NULL, NULL, ?, NULL)",
                (job_id, {NOW!r}, {NOW!r}, {NOW!r},
                 json.dumps(tools) if tools is not None else None),
            )
            conn.execute(
                "INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, submitted_at,"
                " finished_at, updated_at, max_output_tokens) VALUES (?, 1, ?, 'completed',"
                " 0.0, ?, ?, ?, 256)",
                (job_id, {VENDOR_ID!r}, {NOW!r}, {NOW + 1!r}, {NOW + 1!r}),
            )
        # 1.2 updates the job row as its turn moves; each update is a new page version.
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        for n in range(3):
            conn.execute("UPDATE jobs SET state = 'completed', updated_at = ?", ({NOW!r} + n,))
        os._exit(0)
        """  # noqa: S608
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=path.parent)  # noqa: S603


def residue(path: Path) -> bool:
    files = (path, path.with_name(path.name + "-wal"))
    return any(p.exists() and NEEDLE.encode() in p.read_bytes() for p in files)


def wal_empty(path: Path) -> bool:
    wal = path.with_name(path.name + "-wal")
    return not wal.exists() or wal.stat().st_size == 0


def row(store: Store, job_id: str) -> tuple[list | None, int | None]:
    r = store._conn.execute(
        "SELECT tools, tools_redacted FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return (json.loads(r["tools"]) if r["tools"] else None), r["tools_redacted"]


def test_migration_7_removes_stored_credentials_from_the_files(tmp_path):
    path = tmp_path / "broker.db"
    build_v12(
        path, [("job_cred", CREDENTIAL_TOOLS), ("job_clean", CLEAN_TOOLS), ("job_none", None)]
    )
    assert residue(path)  # 1.2 left the credentials in the database files

    store = Store(str(path))
    assert store.schema_version() == len(MIGRATIONS)
    tools, flag = row(store, "job_cred")
    assert flag == 1
    assert tools == redact_tool_credentials(CREDENTIAL_TOOLS)
    assert credential_paths(tools) == []
    assert tools[1]["server_url"] == f"https://mcp.example.com/sse?api_key={REDACTED}"
    assert "authorization" not in tools[1] and "headers" not in tools[1]
    assert row(store, "job_clean") == (CLEAN_TOOLS, 0)
    assert row(store, "job_none") == (None, 0)
    assert store.get_job("job_cred").tools_redacted is True
    assert store.get_job("job_clean").tools_redacted is False
    # Gone from the main file and the log, with the store still open.
    assert not residue(path) and wal_empty(path)
    assert not store.checkpoint_pending()
    store.close()
    assert not residue(path)

    again = Store(str(path))  # restart-idempotent: nothing left to check
    assert again.redact_stored_tools() == 0
    assert row(again, "job_cred")[1] == 1 and row(again, "job_clean") == (CLEAN_TOOLS, 0)
    again.close()


def test_a_sweep_stopped_part_way_continues_on_the_next_start(tmp_path):
    path = tmp_path / "broker.db"
    jobs = [(f"job_{n:04d}", CREDENTIAL_TOOLS) for n in range(REDACT_BATCH + 50)]
    build_v12(path, jobs)
    # The process stops inside the second batch, before it commits.
    code = textwrap.dedent(
        f"""
        import os
        import deferred_broker.store as store_module
        real = store_module.redact_tool_credentials
        calls = []
        def stop_in_second_batch(tools, **options):
            calls.append(1)
            if len(calls) > {REDACT_BATCH!r}:
                os._exit(0)
            return real(tools, **options)
        store_module.redact_tool_credentials = stop_in_second_batch
        store_module.Store({str(path)!r})
        """
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=tmp_path)  # noqa: S603
    check = sqlite3.connect(path)
    counts = dict(
        check.execute(
            "SELECT COALESCE(tools_redacted, -1), COUNT(*) FROM jobs GROUP BY 1"
        ).fetchall()
    )
    check.close()
    assert counts == {1: REDACT_BATCH, -1: 50}  # the first batch committed, whole
    assert residue(path)

    store = Store(str(path))
    flags = {r[0] for r in store._conn.execute("SELECT tools_redacted FROM jobs")}
    assert flags == {1}
    assert not residue(path) and wal_empty(path)
    store.close()


def test_a_busy_checkpoint_leaves_the_pending_row_for_the_retention_sweep(tmp_path):
    path = tmp_path / "broker.db"
    build_v12(path, [("job_cred", CREDENTIAL_TOOLS)])
    # Recover the log first, then hold a read snapshot so the sweep's checkpoint is busy.
    sqlite3.connect(path).execute("SELECT 1 FROM jobs").fetchone()
    reader = sqlite3.connect(path, isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM jobs").fetchone()
    store = Store(str(path))
    assert row(store, "job_cred")[1] == 1
    assert store.checkpoint_pending()
    reader.execute("COMMIT")
    reader.close()
    assert store.checkpoint_truncate()[0] == 0
    assert not store.checkpoint_pending()
    assert not residue(path) and wal_empty(path)
    store.close()


def test_a_deeply_nested_row_keeps_everything_but_its_credentials(tmp_path):
    path = tmp_path / "broker.db"
    build_v12(path, [("job_clean", CLEAN_TOOLS)], deep=600)
    store = Store(str(path))
    # 1.2 had no depth limit. The sweep is iterative, so a deep row is checked like
    # any other: only the credential goes, and a clean deep row is left as stored.
    tools, flag = row(store, "job_deep")
    assert flag == 1 and "authorization" not in tools[0] and "x" in tools[0]
    plain, flag = row(store, "job_deep_plain")
    assert flag == 0 and plain[0]["type"] == "function" and "x" in plain[0]
    assert store.get_job("job_deep_plain").tools_redacted is False
    assert row(store, "job_clean") == (CLEAN_TOOLS, 0)
    assert not residue(path)
    store.close()


async def test_a_redacted_job_is_not_continued_and_a_clean_one_is(make_settings, tmp_path):
    path = tmp_path / "broker.db"
    build_v12(path, [("job_cred", CREDENTIAL_TOOLS), ("job_clean", CLEAN_TOOLS)])
    clock = Clock(NOW + 60)
    sent: list[object] = []

    class Recording(FakeProvider):
        async def continue_(self, previous_vendor_id, request):
            sent.append(request.tools)
            return await super().continue_(previous_vendor_id, request)

    settings = make_settings(BROKER_DB_PATH=str(path))
    providers = {"fake": Recording(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, app):
        body = {"after_turn": 1, "input": "next"}
        refused = await client.post("/jobs/job_cred/continue", json=body, headers=AUTH)
        assert refused.status_code == 409, refused.text
        assert "submit a new job" in refused.json()["detail"]
        assert sent == []  # nothing reached the vendor
        assert app.state.store.latest_turn("job_cred").seq == 1  # no turn reserved

        view = (await client.get("/jobs/job_cred", headers=AUTH)).json()
        assert NEEDLE not in json.dumps(view)

        accepted = await client.post("/jobs/job_clean/continue", json=body, headers=AUTH)
        assert accepted.status_code == 202, accepted.text
        assert sent == [tuple(CLEAN_TOOLS)]
        assert app.state.store.latest_turn("job_clean").state is not JobState.FAILED


async def test_a_new_job_is_stored_as_checked(make_settings, clock):
    tools = [{"type": "function", "name": "f"}]
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        with_tools = await client.post("/jobs", json={**body, "tools": tools}, headers=AUTH)
        without = await client.post("/jobs", json=body, headers=AUTH)
        store: Store = app.state.store
        assert row(store, with_tools.json()["id"]) == (tools, 0)
        assert row(store, without.json()["id"]) == (None, 0)
        assert store.redact_stored_tools() == 0
