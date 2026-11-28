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
