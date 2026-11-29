"""Schema version 5 on a version 1.2 database: built through migrations 1 to 4 with real
rows, then opened by the current Store."""

from __future__ import annotations

import json
import sqlite3

import pytest
from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import MIGRATIONS, Store

NOW = 1_800_000_000.0
USAGE = {"input_tokens": 1000, "cached_input_tokens": 200, "output_tokens": 500}


def build_v12(path: str) -> None:
    """A database as broker 1.2.0 leaves it: schema version 4, a multi-turn job."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:4], start=1):
        conn.execute("BEGIN")
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
        conn.execute("COMMIT")
    job = (
        "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at, deadline,"
        " worst_case_finish, turns_expected, max_output_tokens, instructions, webhook_url,"
        " metadata, decision_reason, estimate, continuation_id, last_error, idempotency_key,"
        " tools, vendor_options, ledger_counted)"
        " VALUES (?, 'fake', 'fake-ok', 'soonest', ?, ?, ?, NULL, ?, 3, 256, NULL, NULL, '{}',"
        " 'r', '{}', NULL, NULL, ?, NULL, NULL, ?)"
    )
    conn.execute(job, ("job_multi", "completed", NOW, NOW + 30, NOW, "order-1", 1))
    conn.execute(job, ("job_single", "queued", NOW, NOW, NOW, None, 0))
    turn = (
        "INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, usage, submitted_at,"
        " finished_at, updated_at, max_output_tokens, ledgered) VALUES (?, ?, ?, ?, 0.0, ?, ?,"
        " ?, ?, 256, ?)"
    )
    usage = json.dumps(USAGE)
    for seq, vendor_id, state, done in (
        (1, "fake:fake-ok:soonest:first:1800000000000:aa", "completed", 1),
        (2, None, "failed", 0),  # a refused follow-up, as 1.2 records it
        (3, "fake:fake-ok:soonest:text:1800000010000:bb", "completed", 1),
    ):
        conn.execute(
            turn,
            (
                "job_multi",
                seq,
                vendor_id,
                state,
                usage if done else None,
                NOW + seq,
                NOW + seq + 1,
                NOW + seq + 1,
                done,
            ),
        )
    conn.execute(
        turn,
        (
            "job_single",
            1,
            "fake:fake-ok:soonest:first:1800000000000:cc",
            "queued",
            None,
            NOW,
            None,
            NOW,
            0,
        ),
    )
    conn.close()


def columns(store: Store, table: str) -> set[str]:
    return {r["name"] for r in store._conn.execute(f"PRAGMA table_info({table})")}


def test_version_5_migrates_a_v12_database(tmp_path):
    path = str(tmp_path / "broker.db")
    build_v12(path)
    store = Store(path)
    assert store.schema_version() >= 5
    assert {"idempotency_key", "after_seq", "request_hash"} <= columns(store, "turns")
    assert columns(store, "inbound_deliveries") == {"source", "webhook_id", "expires_at"}
    assert columns(store, "pending_checkpoint") == {"id", "jobs"}
    assert not store.checkpoint_pending()

    turns = store.turns_for_job("job_multi")
    # Each 1.2 follow-up was inserted right after the then latest turn.
    assert [(t.seq, t.after_seq) for t in turns] == [(1, None), (2, 1), (3, 2)]
    assert all(t.idempotency_key is None and t.request_hash is None for t in turns)
    assert [t.state for t in turns] == [JobState.COMPLETED, JobState.FAILED, JobState.COMPLETED]
    assert turns[0].usage is not None and turns[0].usage.input_tokens == 1000
    assert store.get_job("job_multi").idempotency_key == "order-1"
    assert store.latest_turn("job_single").after_seq is None

    # Keys are unique per job, any number of turns may have none.
    store.insert_turn("job_multi", 4, 0.0, NOW, state=JobState.FAILED, idempotency_key="k")
    store.insert_turn("job_single", 2, 0.0, NOW, state=JobState.FAILED, idempotency_key="k")
    store.insert_turn("job_multi", 5, 0.0, NOW, state=JobState.FAILED)
    store.insert_turn("job_multi", 6, 0.0, NOW, state=JobState.FAILED)
    with pytest.raises(sqlite3.IntegrityError):
        store.insert_turn("job_multi", 7, 0.0, NOW, state=JobState.FAILED, idempotency_key="k")
    assert store.turn_by_idempotency_key("job_multi", "k").seq == 4
    store.close()

    # Opening again migrates nothing and changes nothing.
    again = Store(path)
    assert [(t.seq, t.after_seq) for t in again.turns_for_job("job_multi")][:3] == [
        (1, None),
        (2, 1),
        (3, 2),
    ]
    versions = [r[0] for r in again._conn.execute("SELECT version FROM schema_version")]
    assert versions == sorted(set(versions))
    again.close()


async def test_a_migrated_job_continues_after_its_latest_turn(make_settings, tmp_path):
    path = str(tmp_path / "broker.db")
    build_v12(path)
    clock = Clock(NOW + 60)
    settings = make_settings(BROKER_DB_PATH=path)
    async with running(
        settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        url = "/jobs/job_multi/continue"
        stale = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        assert stale.status_code == 409 and "the latest is turn 3" in stale.text
        response = await client.post(url, json={"after_turn": 3, "input": "x"}, headers=AUTH)
        assert response.status_code == 202, response.text
        turn = app.state.store.latest_turn("job_multi")
        assert (turn.seq, turn.after_seq, turn.state) == (4, 3, JobState.QUEUED)
