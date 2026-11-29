"""A pending WAL checkpoint is serviced on every start and retried on its own, whether or
not retention is on, until wal_checkpoint(TRUNCATE) succeeds: purged content must leave
the database files without a manual checkpoint."""

from __future__ import annotations

import asyncio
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
PURGED = "purged-residue-marker-" * 20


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


def stopped_purge(path: Path) -> None:
    """A purge that committed its deletes and stopped before its checkpoint: the pending
    row is committed and the purged text is still in the -wal file."""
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
    subprocess.run([sys.executable, "-c", code], check=True, cwd=path.parent)  # noqa: S603


async def test_a_checkpoint_blocked_by_a_reader_is_truncated_once_the_reader_ends(
    tmp_path, monkeypatch
):
    """A reader holds a snapshot while the broker starts with retention disabled and a
    purge's checkpoint pending. The start's truncation is blocked; without any manual
    checkpoint call, the broker must remove the purged text from the main file and the
    WAL once the reader is gone."""
    monkeypatch.setattr(retention_module, "CHECKPOINT_RETRY_SECONDS", 0.05, raising=False)
    path = tmp_path / "broker.db"
    stopped_purge(path)
    assert residue(path, PURGED)

    reader = sqlite3.connect(path, isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM jobs").fetchone()
    async with broker(path) as store:
        assert store.get_job("job_a") is None
        # The start's truncation is blocked and leaves the pending row behind.
        assert store.checkpoint_pending()
        await asyncio.sleep(0.3)  # several retries while the reader still holds its snapshot
        assert store.checkpoint_pending() and residue(path, PURGED)

        reader.execute("COMMIT")
        reader.close()
        await until(lambda: not store.checkpoint_pending())
        # Checked while the broker still runs: closing the last connection would
        # checkpoint on its own and hide a missing retry.
        assert not residue(path, PURGED) and wal_empty(path)


async def test_a_purge_stopped_before_its_checkpoint_is_truncated_on_the_next_start(
    make_settings, tmp_path
):
    """A purge commits a delete batch and the process stops before the checkpoint. The
    next start has retention disabled: the pending row survived, but no worker serviced
    it, so the purged text stayed in the files. The start itself must now truncate."""
    path = tmp_path / "broker.db"
    stopped_purge(path)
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
