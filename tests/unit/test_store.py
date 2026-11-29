import sqlite3

import pytest

from deferred_broker.providers.base import ToolCall, Usage
from deferred_broker.states import IllegalTransition, JobState
from deferred_broker.store import MIGRATIONS, Job, Store


def make_job(job_id: str = "job_1") -> Job:
    return Job(
        id=job_id,
        provider="fake",
        model="fake-ok",
        tier="2h",
        state=JobState.QUEUED,
        created_at=1.0,
        updated_at=1.0,
        deadline=None,
        worst_case_finish=7201.0,
        turns_expected=1,
        max_output_tokens=100,
        instructions=None,
        webhook_url=None,
        metadata={"k": "v"},
        decision_reason="test",
        estimate={"a": 1},
        continuation_id=None,
        last_error=None,
    )


def test_migrations_apply_once(tmp_path):
    path = str(tmp_path / "db.sqlite")
    store = Store(path)
    assert store.schema_version() == len(MIGRATIONS)
    store.close()
    again = Store(path)
    assert again.schema_version() == len(MIGRATIONS)
    rows = sqlite3.connect(path).execute("SELECT COUNT(*) FROM schema_version").fetchone()
    assert rows[0] == len(MIGRATIONS)


def test_job_and_turn_round_trip(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job())
    turn = store.insert_turn("job_1", 1, 2.0, now=5.0)
    usage = Usage(input_tokens=10, output_tokens=5)
    store.update_turn(
        turn.id,
        vendor_id="v1",
        state=JobState.COMPLETED,
        usage=usage,
        tool_calls=[ToolCall("c", "n", "{}")],
        overdue=True,
        finished_at=9.0,
    )
    got = store.get_turn(turn.id)
    assert got is not None
    assert got.usage == usage
    assert got.tool_calls == [ToolCall("c", "n", "{}")]
    assert got.overdue is True
    assert store.find_turn_by_vendor_id("fake", "v1") == got
    assert store.find_turn_by_vendor_id("openai", "v1") is None
    job = store.get_job("job_1")
    assert job is not None and job.metadata == {"k": "v"}


def test_illegal_state_changes_raise(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job())
    store.set_job_state("job_1", JobState.FAILED, 2.0)
    with pytest.raises(IllegalTransition):
        store.set_job_state("job_1", JobState.QUEUED, 3.0)
    turn = store.insert_turn("job_1", 1, 2.0, now=5.0)
    store.update_turn(turn.id, state=JobState.CANCELLED)
    with pytest.raises(IllegalTransition):
        store.update_turn(turn.id, state=JobState.IN_PROGRESS)


def test_unknown_turn_field_rejected(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job())
    turn = store.insert_turn("job_1", 1, 2.0, now=5.0)
    with pytest.raises(ValueError, match="unknown"):
        store.update_turn(turn.id, job_id="other")


def test_due_turns_only_active_with_vendor_id(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job())
    t1 = store.insert_turn("job_1", 1, 2.0, now=1.0)
    t2 = store.insert_turn("job_1", 2, 2.0, now=1.0)
    store.update_turn(t1.id, vendor_id="a", next_poll_at=5.0)
    store.update_turn(t2.id, next_poll_at=5.0)  # no vendor id yet
    assert [t.id for t in store.due_turns(10.0, 10)] == [t1.id]
    assert store.due_turns(4.0, 10) == []
    store.update_turn(t1.id, state=JobState.COMPLETED)
    assert store.due_turns(10.0, 10) == []


def test_migration_3_upgrades_a_version_2_database(tmp_path):
    path = str(tmp_path / "db.sqlite")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:2], start=1):
        conn.executescript(script)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
    conn.execute(
        """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
           worst_case_finish, turns_expected, metadata, decision_reason, estimate)
           VALUES ('job_old', 'fake', 'fake-ok', '2h', 'queued', 1, 1, 2, 1, '{}', 'r', '{}')"""
    )
    conn.commit()
    conn.close()
    store = Store(path)
    assert store.schema_version() == len(MIGRATIONS)
    job = store.get_job("job_old")
    assert job is not None and job.tools is None and job.vendor_options is None
    rows = store._conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
    indexes = {r[0] for r in rows}
    assert {"jobs_created", "jobs_state_created", "deliveries_job", "turns_finished"} <= indexes


def test_tools_and_vendor_options_round_trip(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    job = make_job()
    job.tools = [{"type": "function", "name": "lookup", "parameters": {"type": "object"}}]
    job.vendor_options = {"tool_choice": "auto"}
    store.insert_job(job)
    got = store.get_job("job_1")
    assert got is not None
    assert got.tools == job.tools and got.vendor_options == {"tool_choice": "auto"}


def test_list_jobs_summary_and_keyset(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    for job_id, created in (("job_a", 1.0), ("job_b", 2.0), ("job_c", 2.0)):
        job = make_job(job_id)
        job.created_at = created
        store.insert_job(job)
    t1 = store.insert_turn("job_b", 1, 2.0, now=2.0)
    store.update_turn(t1.id, vendor_id="v1", state=JobState.COMPLETED, finished_at=8.0)
    t2 = store.insert_turn("job_b", 2, 2.0, now=9.0)
    store.update_turn(t2.id, overdue=True)
    rows = store.list_jobs(limit=10)
    assert [r.job.id for r in rows] == ["job_c", "job_b", "job_a"]
    b = rows[1]
    assert (b.turns, b.overdue, b.last_finished_at) == (2, True, 8.0)
    assert (rows[0].turns, rows[0].overdue, rows[0].last_finished_at) == (0, False, None)
    after = store.list_jobs(after=(2.0, "job_c"), limit=10)
    assert [r.job.id for r in after] == ["job_b", "job_a"]
    store.set_job_state("job_a", JobState.FAILED, 3.0)
    assert [r.job.id for r in store.list_jobs(states=[JobState.FAILED])] == ["job_a"]
    assert store.list_jobs(provider="openai") == []


def test_billed_turns_since_reads_only_billing_columns(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(make_job())
    done = store.insert_turn("job_1", 1, 2.0, now=1.0)
    usage = Usage(input_tokens=10, output_tokens=5)
    store.update_turn(
        done.id, vendor_id="v1", state=JobState.COMPLETED, usage=usage, finished_at=9.0
    )
    store.insert_turn("job_1", 2, 2.0, now=9.0)  # no usage yet
    [row] = store.billed_turns_since(0.0)
    assert (row.job_id, row.provider, row.model, row.tier) == ("job_1", "fake", "fake-ok", "2h")
    assert row.usage == usage and row.finished_at == 9.0
    assert store.billed_turns_since(9.5) == []


def test_release_idempotency_key(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    job = make_job()
    job.idempotency_key = "k1"
    store.insert_job(job)
    store.release_idempotency_key("job_1")
    assert store.get_job_by_idempotency_key("k1") is None
    assert store.get_job("job_1") is not None


async def test_submit_writes_job_and_first_turn_together(make_settings, clock):
    from conftest import AUTH, running

    from deferred_broker.providers.fake import FakeProvider

    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        store = app.state.store

        def broken(*args, **kwargs):
            raise sqlite3.OperationalError("disk I/O error")

        store.insert_turn = broken
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        with pytest.raises(sqlite3.OperationalError):
            await client.post("/jobs", json=body, headers=AUTH)
        assert store.list_jobs() == []  # the job insert was rolled back with the turn


async def test_success_writes_after_create_are_one_transaction(make_settings, clock):
    from conftest import AUTH, running

    from deferred_broker.providers.fake import FakeProvider

    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        poller = app.state.poller

        def broken(*args, **kwargs):
            raise RuntimeError("apply failed")

        poller.apply = broken
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        with pytest.raises(RuntimeError):
            await client.post("/jobs", json=body, headers=AUTH)
        [summary] = app.state.store.list_jobs()
        # Nothing of the success writes stuck: no vendor id, still submitting, so the
        # stale-submit sweep reports the outcome as unknown later.
        assert summary.job.state is JobState.SUBMITTING
        turn = app.state.store.latest_turn(summary.job.id)
        assert turn.state is JobState.SUBMITTING and turn.vendor_id is None


async def test_cancelling_writes_are_one_transaction(make_settings, clock):
    from conftest import AUTH, running

    from deferred_broker.providers.base import TurnStatus
    from deferred_broker.providers.fake import FakeProvider

    class Accepting(FakeProvider):
        async def cancel(self, vendor_id):
            return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async with running(
        make_settings(), providers={"fake": Accepting(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()

        def broken(*args, **kwargs):
            raise RuntimeError("schedule failed")

        app.state.poller.schedule = broken
        with pytest.raises(RuntimeError):
            await client.post(f"/jobs/{job['id']}/cancel", headers=AUTH)
        assert app.state.store.get_job(job["id"]).state is JobState.QUEUED
        assert app.state.store.latest_turn(job["id"]).state is JobState.QUEUED
