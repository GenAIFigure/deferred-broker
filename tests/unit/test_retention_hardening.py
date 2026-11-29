"""Retention windows: a failed follow-up keeps its job young, and a pending WAL
checkpoint survives a busy reader and a stop until one truncates the log."""

from __future__ import annotations

import logging
import sqlite3
import subprocess
import sys
import textwrap
import time

import pytest
from conftest import AUTH, Clock, running

from deferred_broker.config import Settings
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.retention import DAY_SECONDS, Retention
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store

NOW = 1_800_000_000.0
TOKEN = "test-token-0123456789abcdef"
MARKER = "purge-residue-marker-" * 20
NEEDLE = b"purge-residue-marker-"


class FailingFollowUp(FakeProvider):
    def __init__(self, clock, error: ProviderError) -> None:
        super().__init__(speed=1, clock=clock)
        self.error = error

    async def continue_(self, previous_vendor_id, request):
        raise self.error


@pytest.mark.parametrize(
    "error",
    [
        ProviderError("create outcome unknown", outcome_unknown=True),
        ProviderError("create failed, HTTP 400: no", status_code=400),
    ],
)
async def test_a_failed_follow_up_keeps_an_old_job_from_the_next_purge(make_settings, error):
    clock = Clock()
    vendor = FailingFollowUp(clock, error)
    settings = make_settings(BROKER_RETENTION_DAYS="2")
    async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        for _ in range(20):
            clock.advance(RUN_FOR / 2)
            await app.state.poller.run_once()
        store: Store = app.state.store
        assert store.get_job(job_id).state is JobState.COMPLETED
        clock.advance(3 * DAY_SECONDS)  # the completed job is past retention
        response = await client.post(
            f"/jobs/{job_id}/continue", json={"after_turn": 1, "input": "x"}, headers=AUTH
        )
        assert response.status_code in (422, 502)
        job = store.get_job(job_id)
        failed = store.latest_turn(job_id)
        # Turn and job were written together, at the same instant.
        assert failed.state is JobState.FAILED
        assert job.updated_at == failed.updated_at == clock()
        assert job.last_error == failed.error
        assert app.state.retention.purge_once() == 0
        assert [t.state for t in store.turns_for_job(job_id)] == [
            JobState.COMPLETED,
            JobState.FAILED,
        ]
        # The record still goes once it is old itself.
        clock.advance(3 * DAY_SECONDS)
        assert app.state.retention.purge_once() == 1
        assert store.get_job(job_id) is None


# Pending checkpoint


def settings() -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, "BROKER_RETENTION_DAYS": "2"})


def old_job(store: Store, job_id: str) -> None:
    store.insert_job(
        Job(
            id=job_id,
            provider="fake",
            model="fake-ok",
            tier="2h",
            state=JobState.COMPLETED,
            created_at=0.0,
            updated_at=0.0,
            deadline=None,
            worst_case_finish=7200.0,
            turns_expected=1,
            max_output_tokens=100,
            instructions=MARKER,
            webhook_url=None,
            metadata={},
            decision_reason="test",
            estimate={},
            continuation_id=None,
            last_error=None,
        )
    )
    turn = store.insert_turn(job_id, 1, 2.0, 0.0, state=JobState.COMPLETED)
    store.update_turn(turn.id, output_text=MARKER)


def residue(path) -> bool:
    return any(
        p.exists() and NEEDLE in p.read_bytes() for p in (path, path.with_name(path.name + "-wal"))
    )


def wal_empty(path) -> bool:
    wal = path.with_name(path.name + "-wal")
    return not wal.exists() or wal.stat().st_size == 0


async def test_a_busy_checkpoint_is_retried_by_later_sweeps_until_it_succeeds(tmp_path, caplog):
    path = tmp_path / "db.sqlite"
    store = Store(str(path))
    old_job(store, "job_a")
    retention = Retention(store, settings(), clock=Clock(NOW))
    # Another connection holds a read snapshot from before the purge.
    reader = sqlite3.connect(str(path))
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM jobs").fetchone()
    calls: list[tuple[int, int, int]] = []
    checkpoint = store.checkpoint_truncate

    def spy() -> tuple[int, int, int]:
        calls.append(checkpoint())
        return calls[-1]

    store.checkpoint_truncate = spy  # type: ignore[method-assign]
    with caplog.at_level(logging.WARNING, logger="deferred_broker.retention"):
        started = time.monotonic()
        assert await retention.run_once() == 1
        # The checkpoint gives up at once; it does not wait for the busy timeout.
        assert time.monotonic() - started < 2.0
    assert calls[-1][0] == 1 and store.checkpoint_pending()
    assert any("checkpoint blocked" in r.getMessage() for r in caplog.records)
    assert residue(path)

    # A sweep that deletes nothing still checkpoints, and still finds the reader.
    assert await retention.run_once() == 0
    assert len(calls) == 2 and calls[-1][0] == 1 and store.checkpoint_pending()

    reader.rollback()
    reader.close()
    assert await retention.run_once() == 0
    assert len(calls) == 3 and calls[-1][0] == 0
    assert not store.checkpoint_pending()
    assert not residue(path) and wal_empty(path)

    # Nothing pending: the next empty sweep does not checkpoint.
    assert await retention.run_once() == 0
    assert len(calls) == 3
    store.close()


def test_a_stop_between_the_delete_and_the_checkpoint_is_caught_up(tmp_path):
    path = tmp_path / "db.sqlite"
    # A separate process purges and dies right after the delete commits, before the
    # checkpoint, without closing the database (which would checkpoint on its own).
    code = textwrap.dedent(
        f"""
        import os
        from deferred_broker.states import JobState
        from deferred_broker.store import Job, Store
        marker = {MARKER!r}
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
    assert residue(path)  # the purged text is still in the files

    store = Store(str(path))
    assert store.get_job("job_a") is None
    assert store.checkpoint_pending()
    retention = Retention(store, settings(), clock=Clock(NOW))
    assert retention.purge_once() == 0  # nothing left to delete, the checkpoint still runs
    assert not store.checkpoint_pending()
    assert not residue(path) and wal_empty(path)
    store.close()


def test_the_pending_row_commits_with_the_deletes(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    old_job(store, "job_a")
    old_job(store, "job_b")
    assert not store.checkpoint_pending()
    assert store.purge_batch(NOW, 1) == 1
    assert store.checkpoint_pending()
    assert store.purge_batch(NOW, 1) == 1
    jobs = store._conn.execute("SELECT jobs FROM pending_checkpoint").fetchone()[0]
    assert jobs == 2  # one row, counting both batches
    assert store.purge_batch(NOW, 1) == 0
    assert store.checkpoint_truncate()[0] == 0
    assert not store.checkpoint_pending()
    # The busy timeout of the connection is back to what it was.
    assert store._conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    store.close()
