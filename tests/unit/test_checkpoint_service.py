"""A pending WAL checkpoint is serviced on every start and retried on its own, whether or
not retention is on, until wal_checkpoint(TRUNCATE) succeeds: erased tool credentials
and purged content must leave the database files without a manual checkpoint."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
import sys
import textwrap
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from conftest import TOKEN, Clock, running

import deferred_broker.retention as retention_module
from deferred_broker.app import create_app
from deferred_broker.config import Settings
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.retention import Checkpointer
from deferred_broker.store import Store

NOW = 1_800_000_000.0
NEEDLE = "SENTINEL-schema4-credential-0123456789abcdef"
CREDENTIAL_TOOLS = [
    {"type": "function", "name": "lookup", "parameters": {"type": "object"}},
    {
        "type": "mcp",
        "server_label": "wiki",
        "server_url": f"https://mcp.example.com/sse?api_key={NEEDLE}",
        "authorization": NEEDLE,
        "headers": {"X-Api-Key": NEEDLE},
    },
]
PURGED = "purged-residue-marker-" * 20
VENDOR_ID = "fake:fake-ok:soonest:first:1800000000000:aa"


def build_schema4(path: Path) -> None:
    """A database as broker 1.2.0 leaves it after a stop: schema version 4 (the migrations
    of 1.2.0, unchanged since), secure_delete on, WAL mode, a job whose tool declarations
    hold a credential, and the latest writes still in the -wal file (the process exits
    without closing, so no checkpoint on close)."""
    code = textwrap.dedent(
        f"""
        import json, os, sqlite3
        from deferred_broker.store import MIGRATIONS
        conn = sqlite3.connect({str(path)!r}, isolation_level=None)
        conn.execute("PRAGMA secure_delete = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("CREATE TABLE schema_version (version INTEGER)")
        for version, script in enumerate(MIGRATIONS[:4], start=1):
            conn.execute("BEGIN")
            for statement in script.split(";"):
                if statement.strip():
                    conn.execute(statement)
            conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
            conn.execute("COMMIT")
        conn.execute(
            "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,"
            " deadline, worst_case_finish, turns_expected, max_output_tokens, instructions,"
            " webhook_url, metadata, decision_reason, estimate, continuation_id, last_error,"
            " idempotency_key, tools, vendor_options, ledger_counted) VALUES ('job_cred',"
            " 'fake', 'fake-ok', 'soonest', 'queued', ?, ?, NULL, ?, 2, 256, NULL, NULL,"
            " '{{}}', 'r', '{{}}', NULL, NULL, NULL, ?, NULL, 0)",
            ({NOW!r}, {NOW!r}, {NOW!r}, json.dumps({CREDENTIAL_TOOLS!r})),
        )
        conn.execute(
            "INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, submitted_at,"
            " finished_at, updated_at, max_output_tokens, ledgered) VALUES ('job_cred', 1,"
            " ?, 'completed', 0.0, ?, ?, ?, 256, 0)",
            ({VENDOR_ID!r}, {NOW!r}, {NOW + 1!r}, {NOW + 1!r}),
        )
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        # 1.2 updates the job row as its turn moves; each update is a new page version.
        for n in range(3):
            conn.execute("UPDATE jobs SET state = 'completed', updated_at = ?", ({NOW!r} + n,))
        os._exit(0)
        """  # noqa: S608
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=path.parent)  # noqa: S603


def residue(path: Path, needle: str) -> bool:
    files = (path, path.with_name(path.name + "-wal"))
    return any(p.exists() and needle.encode() in p.read_bytes() for p in files)


def wal_empty(path: Path) -> bool:
    wal = path.with_name(path.name + "-wal")
    return not wal.exists() or wal.stat().st_size == 0


def settings(path: Path) -> Settings:
    # No BROKER_RETENTION_DAYS: retention is off, so no purge sweep ever runs.
    return Settings.from_env(
        {"BROKER_API_TOKEN": TOKEN, "BROKER_DB_PATH": str(path), "BROKER_FAKE_SPEED": "1"}
    )


@asynccontextmanager
async def broker(path: Path) -> AsyncIterator[Store]:
    """The broker as it runs in production: lifespan with its background tasks."""
    clock = Clock(NOW + 60)
    app = create_app(
        settings(path),
        providers={"fake": FakeProvider(speed=1, clock=clock)},
        clock=clock,
        background=True,
        configure_logging=False,
    )
    async with app.router.lifespan_context(app):
        assert app.state.retention.enabled is False
        yield app.state.store


async def until(condition, seconds: float = 5.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.02)


async def test_a_scrub_blocked_by_a_reader_is_truncated_once_the_reader_ends(tmp_path, monkeypatch):
    """A reader holds a snapshot across migration 7 on a schema 4 (1.2) database, with
    retention disabled. The scrub cleans the stored field, but its truncation is blocked
    and nothing retried it: the credential stayed in the database files after the reader
    ended. Without any manual checkpoint call, the broker must now remove it from the
    main file and the WAL once the reader is gone."""
    monkeypatch.setattr(retention_module, "CHECKPOINT_RETRY_SECONDS", 0.05, raising=False)
    path = tmp_path / "broker.db"
    build_schema4(path)
    assert residue(path, NEEDLE)  # 1.2 left the credential in the files

    reader = sqlite3.connect(path, isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM jobs").fetchone()
    async with broker(path) as store:
        tools = store.get_job("job_cred").tools
        assert tools is not None and NEEDLE not in json.dumps(tools)
        # The scrub's truncation is blocked and leaves the pending row behind.
        assert store.checkpoint_pending()
        await asyncio.sleep(0.3)  # several retries while the reader still holds its snapshot
        assert store.checkpoint_pending() and residue(path, NEEDLE)

        reader.execute("COMMIT")
        reader.close()
        await until(lambda: not store.checkpoint_pending())
        # Checked while the broker still runs: closing the last connection would
        # checkpoint on its own and hide a missing retry.
        assert not residue(path, NEEDLE) and wal_empty(path)


async def test_a_purge_stopped_before_its_checkpoint_is_truncated_on_the_next_start(
    make_settings, tmp_path
):
    """A purge commits a delete batch and the process stops before the checkpoint. The
    next start has retention disabled: the pending row survived, but no worker serviced
    it, so the purged text stayed in the files. The start itself must now truncate."""
    path = tmp_path / "broker.db"
    code = textwrap.dedent(
        f"""
        import os
        from deferred_broker.states import JobState
        from deferred_broker.store import Job, Store
        marker = {PURGED!r}
        store = Store({str(path)!r})
        store.insert_job(Job("job_a", "fake", "fake-ok", "2h", JobState.COMPLETED, 0.0, 0.0,
                             None, 7200.0, 1, 100, marker, None, {{}}, "test", {{}}, None, None))
        turn = store.insert_turn("job_a", 1, 2.0, 0.0, state=JobState.COMPLETED)
        store.update_turn(turn.id, output_text=marker)
        assert store.purge_batch({NOW!r}, 10) == 1
        os._exit(0)
        """
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=tmp_path)  # noqa: S603
    assert residue(path, PURGED)

    async with running(make_settings(BROKER_DB_PATH=str(path))) as (_, app):
        store: Store = app.state.store
        assert app.state.retention.enabled is False
        assert store.get_job("job_a") is None
        assert not store.checkpoint_pending()
        assert not residue(path, PURGED) and wal_empty(path)


def test_the_service_checkpoints_only_while_work_is_pending(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    calls: list[tuple[int, int, int]] = []
    checkpoint = store.checkpoint_truncate

    def spy() -> tuple[int, int, int]:
        calls.append(checkpoint())
        return calls[-1]

    store.checkpoint_truncate = spy  # type: ignore[method-assign]
    service = Checkpointer(store)
    assert service.service() is True and calls == []

    store._conn.execute("INSERT INTO pending_checkpoint (id, jobs) VALUES (1, 1)")
    reader = sqlite3.connect(tmp_path / "db.sqlite", isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM jobs").fetchone()
    assert service.service() is False and calls[-1][0] == 1
    assert store.checkpoint_pending()
    reader.execute("COMMIT")
    reader.close()
    assert service.service() is True and calls[-1][0] == 0
    assert not store.checkpoint_pending()
    assert service.service() is True and len(calls) == 2
    store.close()
