"""Retention purge: what goes, what always stays, batches, config and the task."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from dataclasses import asdict

import pytest
from pydantic import ValidationError

from deferred_broker.config import Settings
from deferred_broker.providers.base import Usage
from deferred_broker.retention import DAY_SECONDS, Retention
from deferred_broker.states import FINAL, JobState
from deferred_broker.store import Delivery, Job, Store

NOW = 1_800_000_000.0
TOKEN = "test-token-0123456789abcdef"


def settings(**env: str) -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})


def make_job(job_id: str, state: JobState, updated_at: float, key: str | None = None) -> Job:
    return Job(
        id=job_id,
        provider="fake",
        model="fake-ok",
        tier="2h",
        state=state,
        created_at=updated_at,
        updated_at=updated_at,
        deadline=None,
        worst_case_finish=updated_at + 7200,
        turns_expected=1,
        max_output_tokens=100,
        instructions="secret instructions",
        webhook_url=None,
        metadata={},
        decision_reason="test",
        estimate={},
        continuation_id=None,
        last_error=None,
        idempotency_key=key,
    )


def add_job(
    store: Store,
    job_id: str,
    state: JobState,
    updated_at: float = 0.0,
    turn_state: JobState | None = None,
    key: str | None = None,
) -> None:
    """A job and one turn in ``turn_state`` (the job's state by default), at an old time."""
    store.insert_job(make_job(job_id, state, updated_at, key))
    store.insert_turn(job_id, 1, 2.0, updated_at, state=turn_state or state)


def add_delivery(store: Store, job_id: str, state: str) -> None:
    store.insert_delivery(
        Delivery(
            id=f"msg_{job_id}_{state}",
            job_id=job_id,
            event_type="job.completed",
            payload="{}",
            state=state,
            attempts=0,
            next_attempt_at=0.0,
            created_at=0.0,
            last_status=None,
            last_error=None,
            delivered_at=None,
        )
    )


def job_ids(store: Store) -> set[str]:
    return {r[0] for r in store._conn.execute("SELECT id FROM jobs")}


# Configuration


def test_retention_is_off_by_default_and_when_empty():
    assert settings().retention_days is None
    assert settings(BROKER_RETENTION_DAYS="").retention_days is None
    assert settings(BROKER_RETENTION_DAYS="  ").retention_days is None
    s = settings()
    assert (s.purge_interval_seconds, s.purge_batch) == (3600.0, 500)


def test_retention_must_outlast_webhook_retries():
    # Default BROKER_WEBHOOK_MAX_AGE_SECONDS is one day, so the minimum is two days.
    assert settings(BROKER_RETENTION_DAYS="2").retention_days == 2.0
    with pytest.raises(ValidationError) as info:
        settings(BROKER_RETENTION_DAYS="1.5")
    text = str(info.value)
    assert "BROKER_RETENTION_DAYS" in text and "BROKER_WEBHOOK_MAX_AGE_SECONDS" in text
    short = settings(BROKER_RETENTION_DAYS="1.5", BROKER_WEBHOOK_MAX_AGE_SECONDS="3600")
    assert short.retention_days == 1.5
    with pytest.raises(ValidationError):
        settings(BROKER_RETENTION_DAYS="10", BROKER_WEBHOOK_MAX_AGE_SECONDS=str(10 * 86400))


@pytest.mark.parametrize(
    "env",
    [
        {"BROKER_RETENTION_DAYS": "0"},
        {"BROKER_RETENTION_DAYS": "-3"},
        {"BROKER_RETENTION_DAYS": "nan"},
        {"BROKER_RETENTION_DAYS": "inf"},
        {"BROKER_RETENTION_DAYS": "soon"},
        {"BROKER_PURGE_INTERVAL_SECONDS": "59"},
        {"BROKER_PURGE_INTERVAL_SECONDS": "inf"},
        {"BROKER_PURGE_BATCH": "0"},
        {"BROKER_PURGE_BATCH": "2001"},
        {"BROKER_PURGE_BATCH": "10000"},
    ],
)
def test_bad_retention_settings_are_refused(env):
    with pytest.raises(ValidationError):
        settings(**env)


def test_retention_limits_are_accepted():
    # A batch blocks the event loop while it runs, so its size is capped at 2000.
    s = settings(BROKER_PURGE_INTERVAL_SECONDS="60", BROKER_PURGE_BATCH="2000")
    assert (s.purge_interval_seconds, s.purge_batch) == (60.0, 2000)
    assert settings(BROKER_PURGE_BATCH="1").purge_batch == 1


# Purge rules


def test_secure_delete_is_on(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    assert store._conn.execute("PRAGMA secure_delete").fetchone()[0] == 1


@pytest.mark.parametrize("state", sorted(set(JobState) - FINAL))
def test_jobs_that_are_not_finished_are_never_purged(tmp_path, state):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_old", state, updated_at=-1e12)  # far older than any cutoff
    assert store.purge_finished(cutoff=NOW, batch=10) == 0
    assert job_ids(store) == {"job_old"}
    assert len(store.turns_for_job("job_old")) == 1


@pytest.mark.parametrize("state", sorted(FINAL))
def test_old_finished_jobs_are_purged_with_turns_and_deliveries(tmp_path, state):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_old", state, updated_at=NOW - 10)
    add_delivery(store, "job_old", "delivered")
    add_delivery(store, "job_old", "failed")
    add_job(store, "job_new", state, updated_at=NOW)  # not before the cutoff
    assert store.purge_finished(cutoff=NOW, batch=10) == 1
    assert job_ids(store) == {"job_new"}
    assert store.turns_for_job("job_old") == []
    assert store.deliveries_for_job("job_old") == []
    assert store.get_job("job_old") is None


def test_a_pending_delivery_blocks_the_purge(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_hook", JobState.COMPLETED)
    add_delivery(store, "job_hook", "pending")
    add_delivery(store, "job_hook", "delivered")
    assert store.purge_finished(cutoff=NOW, batch=10) == 0
    assert job_ids(store) == {"job_hook"}
    assert len(store.deliveries_for_job("job_hook")) == 2
    store._conn.execute("UPDATE deliveries SET state = 'failed' WHERE state = 'pending'")
    assert store.purge_finished(cutoff=NOW, batch=10) == 1


def test_a_completed_job_with_a_follow_up_in_flight_is_kept(tmp_path):
    # POST /continue on a completed job inserts a submitting turn while the job is
    # still completed; the vendor call must not lose its record.
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_c", JobState.COMPLETED)
    store.insert_turn("job_c", 2, 2.0, 0.0, state=JobState.SUBMITTING)
    assert store.purge_finished(cutoff=NOW, batch=10) == 0
    assert job_ids(store) == {"job_c"}


def test_purge_runs_in_batches_until_a_short_one(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "db.sqlite"))
    for i in range(7):
        add_job(store, f"job_{i}", JobState.COMPLETED, updated_at=float(i))
    add_job(store, "job_wait", JobState.REQUIRES_ACTION)
    sizes: list[int] = []
    original = store.purge_batch

    def spy(cutoff: float, batch: int, *, skip=None) -> int:
        # No transaction is open between batches, so other writers get the lock.
        assert store._tx_depth == 0
        sizes.append(original(cutoff, batch, skip=skip))
        return sizes[-1]

    monkeypatch.setattr(store, "purge_batch", spy)
    assert store.purge_finished(cutoff=NOW, batch=3) == 7
    assert sizes == [3, 3, 1]
    assert job_ids(store) == {"job_wait"}


def test_purge_batch_exact_multiple_ends_on_an_empty_batch(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "db.sqlite"))
    for i in range(4):
        add_job(store, f"job_{i}", JobState.FAILED)
    sizes: list[int] = []
    original = store.purge_batch

    def spy(cutoff: float, batch: int, *, skip=None) -> int:
        sizes.append(original(cutoff, batch, skip=skip))
        return sizes[-1]

    monkeypatch.setattr(store, "purge_batch", spy)
    assert store.purge_finished(cutoff=NOW, batch=2) == 4
    assert sizes == [2, 2, 0]


def test_purge_oldest_first_and_keep_going_stops_the_loop(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    for i in range(5):
        add_job(store, f"job_{i}", JobState.CANCELLED, updated_at=float(10 - i))
    calls = iter([True, False])
    assert store.purge_finished(cutoff=NOW, batch=2, keep_going=lambda: next(calls)) == 2
    assert job_ids(store) == {"job_0", "job_1", "job_2"}  # the two oldest went first
    assert store.purge_finished(cutoff=NOW, batch=2, keep_going=lambda: False) == 0
    with pytest.raises(ValueError):
        store.purge_finished(cutoff=NOW, batch=0)


def test_an_unledgered_billed_turn_is_ledgered_before_the_purge(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_raw", JobState.COMPLETED)
    # Written around update_turn, so the ledger has not seen it; final usage at the
    # priced vendor tier, as the poller records it.
    usage = json.dumps(asdict(Usage(input_tokens=1000, output_tokens=500)))
    store._conn.execute(
        """UPDATE turns SET usage = ?, finished_at = 5.0, usage_basis = 'final',
           vendor_tier = '2h'""",
        (usage,),
    )
    assert store.ledger_entries() == []
    assert store.purge_finished(cutoff=NOW, batch=10) == 1
    (entry,) = store.ledger_entries()
    assert (entry.jobs, entry.turns, entry.input_tokens) == (1, 1, 1000)


def test_purged_idempotency_key_can_be_used_again(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_a", JobState.COMPLETED, key="order-42")
    assert store.purge_finished(cutoff=NOW, batch=10) == 1
    assert store.get_job_by_idempotency_key("order-42") is None
    add_job(store, "job_b", JobState.QUEUED, updated_at=NOW, key="order-42")
    found = store.get_job_by_idempotency_key("order-42")
    assert found is not None and found.id == "job_b"


def test_secure_delete_overwrites_purged_text(tmp_path):
    path = tmp_path / "db.sqlite"
    store = Store(str(path))
    marker = "purge-marker-" + "x" * 200
    store.insert_job(make_job("job_s", JobState.COMPLETED, 0.0))
    store._conn.execute("UPDATE jobs SET instructions = ?", (marker,))
    store._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    assert marker.encode() in path.read_bytes()
    assert store.purge_finished(cutoff=NOW, batch=10) == 1
    store._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    assert marker.encode() not in path.read_bytes()


# The retention task


class Clock:
    def __init__(self, now: float) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def test_purge_once_uses_the_clock_and_retention_days(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    clock = Clock(NOW)
    add_job(store, "job_3d", JobState.COMPLETED, updated_at=NOW - 3 * DAY_SECONDS)
    add_job(store, "job_1d", JobState.COMPLETED, updated_at=NOW - 1 * DAY_SECONDS)
    retention = Retention(store, settings(BROKER_RETENTION_DAYS="2"), clock=clock)
    assert retention.cutoff() == NOW - 2 * DAY_SECONDS
    assert retention.purge_once() == 1
    assert job_ids(store) == {"job_1d"}
    clock.now += 2 * DAY_SECONDS
    assert retention.purge_once() == 1
    assert job_ids(store) == set()


def test_retention_off_purges_nothing(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_ancient", JobState.COMPLETED, updated_at=-1e12)
    retention = Retention(store, settings(), clock=Clock(NOW))
    assert not retention.enabled and retention.cutoff() is None
    assert retention.purge_once() == 0
    asyncio.run(asyncio.wait_for(retention.run(), timeout=1))  # returns at once
    assert job_ids(store) == {"job_ancient"}


async def test_run_purges_soon_after_start_and_logs_the_count(tmp_path, caplog):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_old", JobState.COMPLETED)
    retention = Retention(
        store, settings(BROKER_RETENTION_DAYS="2"), clock=Clock(NOW), first_delay=0
    )
    with caplog.at_level(logging.INFO, logger="deferred_broker.retention"):
        task = asyncio.create_task(retention.run())
        for _ in range(200):
            if not job_ids(store):
                break
            await asyncio.sleep(0.01)
        assert job_ids(store) == set()
        assert not task.done()  # now waiting for the next interval
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    records = [r for r in caplog.records if r.getMessage() == "retention purge done"]
    assert records and records[0].__dict__["jobs_purged"] == 1


class FailingStore:
    def __init__(self) -> None:
        self.calls = 0

    def purge_batch(self, cutoff, batch, *, skip=None):
        self.calls += 1
        raise RuntimeError("disk on fire")


async def test_a_purge_error_never_stops_the_loop(caplog):
    store = FailingStore()
    retention = Retention(
        store,  # type: ignore[arg-type]
        settings(BROKER_RETENTION_DAYS="2", BROKER_PURGE_INTERVAL_SECONDS="60"),
        clock=Clock(NOW),
        first_delay=0,
    )
    with caplog.at_level(logging.ERROR, logger="deferred_broker.retention"):
        task = asyncio.create_task(retention.run())
        for _ in range(200):
            if store.calls:
                break
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        assert store.calls == 1 and not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert any(r.getMessage() == "retention purge error" for r in caplog.records)


class LoopStore:
    """Records the thread of each batch; full batches until ``full`` runs out."""

    def __init__(self, full: int) -> None:
        self.full = full
        self.threads: list[int] = []
        self.in_batch = False

    def purge_batch(self, cutoff, batch, *, skip=None):
        self.in_batch = True
        try:
            self.threads.append(threading.get_ident())
            if self.full:
                self.full -= 1
                return batch
            return 0
        finally:
            self.in_batch = False

    def checkpoint_truncate(self) -> tuple[int, int, int]:
        assert not self.in_batch
        return (0, 0, 0)


async def test_batches_run_on_the_loop_thread_and_yield_between(monkeypatch):
    store = LoopStore(full=2)
    retention = Retention(
        store,  # type: ignore[arg-type]
        settings(BROKER_RETENTION_DAYS="2", BROKER_PURGE_BATCH="5"),
        clock=Clock(NOW),
    )
    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while True:
            assert not store.in_batch  # the loop never runs inside a batch
            ticks += 1
            await asyncio.sleep(0)

    other = asyncio.create_task(ticker())
    assert await retention.run_once() == 10
    other.cancel()
    assert store.threads == [threading.get_ident()] * 3
    assert ticks >= 2  # the loop ran other work during the pauses


async def test_cancel_lands_between_batches_and_stops_the_purge():
    store = LoopStore(full=100)
    retention = Retention(
        store,  # type: ignore[arg-type]
        settings(BROKER_RETENTION_DAYS="2"),
        clock=Clock(NOW),
    )
    task = asyncio.create_task(retention.run_once())
    await asyncio.sleep(0.12)  # a few pauses
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    ran = len(store.threads)
    assert 1 <= ran < 100 and not store.in_batch
    await asyncio.sleep(0.12)
    assert len(store.threads) == ran  # nothing runs after the cancel


def test_jobs_whose_lock_is_held_are_skipped(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    for i in range(4):
        add_job(store, f"job_{i}", JobState.COMPLETED, updated_at=float(i))
    held = {"job_0", "job_2"}
    # Skipped jobs do not shorten a batch: two purgeable jobs fill a batch of two.
    assert store.purge_batch(NOW, 2, skip=held.__contains__) == 2
    assert job_ids(store) == held
    assert store.purge_finished(NOW, 2, skip=held.__contains__) == 0
    assert store.purge_finished(NOW, 2) == 2


async def test_a_job_under_its_per_job_lock_is_not_purged(tmp_path):
    from deferred_broker.poller import JobLocks

    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_busy", JobState.COMPLETED)
    add_job(store, "job_idle", JobState.COMPLETED)
    locks = JobLocks()
    retention = Retention(
        store, settings(BROKER_RETENTION_DAYS="2"), clock=Clock(NOW), skip=locks.is_held
    )
    async with locks.hold("job_busy"):
        assert await retention.run_once() == 1
        assert job_ids(store) == {"job_busy"}
    assert await retention.run_once() == 1
    assert job_ids(store) == set()


async def test_a_job_whose_lock_is_waited_for_is_not_purged(tmp_path):
    # Between a release and the moment the waiting coroutine runs, nobody holds the
    # lock, but a queued /continue is about to load the job: is_busy covers that gap.
    from deferred_broker.poller import JobLocks

    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_busy", JobState.COMPLETED)
    add_job(store, "job_idle", JobState.COMPLETED)
    locks = JobLocks()
    retention = Retention(
        store, settings(BROKER_RETENTION_DAYS="2"), clock=Clock(NOW), skip=locks.is_busy
    )
    release = asyncio.Event()
    seen: list[tuple[bool, bool, set[str]]] = []

    async def holder() -> None:
        async with locks.hold("job_busy"):
            await release.wait()

    async def waiter() -> None:
        async with locks.hold("job_busy"):
            seen.append((locks.is_held("job_busy"), locks.is_busy("job_busy"), job_ids(store)))

    first = asyncio.create_task(holder())
    await asyncio.sleep(0)
    second = asyncio.create_task(waiter())
    await asyncio.sleep(0)
    assert locks.is_held("job_busy") and locks.is_busy("job_busy")
    release.set()
    await asyncio.sleep(0)  # the holder released; the waiter is woken but has not run
    assert not locks.is_held("job_busy")
    assert locks.is_busy("job_busy")
    assert await retention.run_once() == 1  # only job_idle
    await asyncio.gather(first, second)
    assert seen == [(True, True, {"job_busy"})]  # the waiter still found its job
    assert not locks.is_busy("job_busy")
    assert await retention.run_once() == 1
    assert job_ids(store) == set()


async def test_the_app_skips_jobs_whose_lock_is_busy(tmp_path):
    from conftest import running

    s = settings(BROKER_DB_PATH=str(tmp_path / "broker.db"), BROKER_RETENTION_DAYS="2")
    async with running(s) as (_, app):
        assert app.state.retention._skip == app.state.poller.locks.is_busy


# Query cost


def test_purge_select_walks_the_index_without_a_temp_sort(tmp_path):
    from deferred_broker.store import PURGE_SELECT, PURGE_STATES, purge_select_params

    store = Store(str(tmp_path / "db.sqlite"))
    for i in range(50):
        add_job(store, f"job_{i}", JobState.COMPLETED, updated_at=float(i))
    store._conn.execute("ANALYZE")
    assert set(PURGE_STATES) == {s.value for s in FINAL}
    for state in PURGE_STATES:
        rows = store._conn.execute(
            "EXPLAIN QUERY PLAN " + PURGE_SELECT, purge_select_params(state, NOW)
        ).fetchall()
        plan = "\n".join(str(row[3]) for row in rows)
        assert "TEMP B-TREE" not in plan, plan
        assert "SEARCH j USING INDEX jobs_purge (state=? AND updated_at<?)" in plan, plan


def test_a_batch_reads_only_the_rows_it_needs(tmp_path):
    # The scan stops once the batch is full: skip() sees the batch and no more rows.
    store = Store(str(tmp_path / "db.sqlite"))
    for i in range(40):
        add_job(store, f"job_{i:02d}", JobState.COMPLETED, updated_at=float(i))
    asked: list[str] = []

    def skip(job_id: str) -> bool:
        asked.append(job_id)
        return False

    assert store.purge_batch(NOW, 3, skip=skip) == 3
    assert asked == ["job_00", "job_01", "job_02"]


def test_a_batch_fills_state_by_state_oldest_first(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    # Interleaved times across the four final states, plus jobs that must stay.
    states = sorted(FINAL)
    for i in range(12):
        add_job(store, f"job_{i:02d}", states[i % 4], updated_at=float(i))
    add_job(store, "job_hook", JobState.FAILED, updated_at=-5.0)
    add_delivery(store, "job_hook", "pending")
    add_job(store, "job_follow", JobState.COMPLETED, updated_at=-5.0)
    store.insert_turn("job_follow", 2, 2.0, 0.0, state=JobState.SUBMITTING)
    add_job(store, "job_young", JobState.CANCELLED, updated_at=NOW)
    by_state: dict[str, list[str]] = {}
    for i in range(12):
        by_state.setdefault(states[i % 4].value, []).append(f"job_{i:02d}")
    from deferred_broker.store import PURGE_STATES

    first, second = PURGE_STATES[0], PURGE_STATES[1]
    # A batch of 4 takes the three jobs of the first state, then the oldest of the next.
    assert store.purge_batch(NOW, 4) == 4
    gone = {f"job_{i:02d}" for i in range(12)} - job_ids(store)
    assert gone == {*by_state[first], by_state[second][0]}
    assert store.purge_finished(NOW, 4) == 8
    assert job_ids(store) == {"job_hook", "job_follow", "job_young"}


# Residue in the write-ahead log


def _file_has(path, needle: bytes) -> bool:
    return path.exists() and needle in path.read_bytes()


@pytest.mark.parametrize("mode", ["run_once", "purge_once"])
async def test_a_purge_run_leaves_no_content_in_the_db_or_the_wal(tmp_path, mode, caplog):
    path = tmp_path / "db.sqlite"
    wal = tmp_path / "db.sqlite-wal"
    store = Store(str(path))
    marker = "wal-residue-marker-" * 20
    add_job(store, "job_s", JobState.COMPLETED)
    store._conn.execute("UPDATE jobs SET instructions = ?", (marker,))
    store._conn.execute("UPDATE turns SET output_text = ?", (marker,))
    needle = b"wal-residue-marker-"
    # Written but not checkpointed: the content sits in the -wal file.
    assert _file_has(wal, needle)
    retention = Retention(store, settings(BROKER_RETENTION_DAYS="2"), clock=Clock(NOW))
    with caplog.at_level(logging.DEBUG, logger="deferred_broker.retention"):
        purged = await retention.run_once() if mode == "run_once" else retention.purge_once()
    assert purged == 1
    assert not _file_has(path, needle)
    assert not _file_has(wal, needle)
    assert not wal.exists() or wal.stat().st_size == 0
    (record,) = [r for r in caplog.records if r.getMessage() == "retention checkpoint done"]
    assert record.levelno == logging.DEBUG
    assert record.__dict__["busy"] == 0
    assert record.__dict__["wal_frames"] == record.__dict__["checkpointed_frames"] >= 0
    store.close()


async def test_no_checkpoint_when_nothing_was_purged(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "db.sqlite"))
    add_job(store, "job_young", JobState.COMPLETED, updated_at=NOW)
    calls: list[int] = []
    monkeypatch.setattr(store, "checkpoint_truncate", lambda: calls.append(1) or (0, 0, 0))
    retention = Retention(store, settings(BROKER_RETENTION_DAYS="2"), clock=Clock(NOW))
    assert await retention.run_once() == 0
    assert retention.purge_once() == 0
    assert calls == []


def test_checkpoint_truncate_without_wal_is_harmless():
    store = Store(":memory:")
    assert store.checkpoint_truncate() == (0, -1, -1)
