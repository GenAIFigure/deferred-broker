"""Whether a job's stored tools were rewritten is never unknown: the column holds only
the integers 0 and 1, and a row that holds anything else is read as rewritten, so its
tools are never resent (fail closed)."""

from __future__ import annotations

import sqlite3

import pytest

from deferred_broker.states import JobState
from deferred_broker.store import Job, Store, _job

NOW = 1_800_000_000.0


def stored(store: Store, job_id: str) -> None:
    store.insert_job(
        Job(
            job_id,
            "fake",
            "fake-ok",
            "soonest",
            JobState.COMPLETED,
            NOW,
            NOW,
            None,
            NOW,
            1,
            256,
            None,
            None,
            {},
            "r",
            {},
            None,
            None,
            tools=[{"type": "function", "name": "lookup", "parameters": {"type": "object"}}],
        )
    )


def test_the_column_refuses_an_unknown_value(tmp_path):
    store = Store(str(tmp_path / "broker.db"))
    stored(store, "job_a")
    assert store.get_job("job_a").tools_redacted is False
    with pytest.raises(sqlite3.IntegrityError):
        store._conn.execute("UPDATE jobs SET tools_redacted = NULL WHERE id = 'job_a'")
    store.close()


def test_a_row_without_an_answer_is_read_as_rewritten(tmp_path):
    store = Store(str(tmp_path / "broker.db"))
    stored(store, "job_a")
    row = dict(store._conn.execute("SELECT * FROM jobs WHERE id = 'job_a'").fetchone())
    store.close()
    assert _job(row).tools_redacted is False
    assert _job({**row, "tools_redacted": None}).tools_redacted is True
    assert _job({**row, "tools_redacted": 1}).tools_redacted is True


# SQLite stores these in an INTEGER column as they are (type affinity does not turn
# them into numbers): empty and other text, a blob, and integers other than 0 and 1.
NOT_A_FLAG = ["", b"", "yes", b"\x00", 2, -1]


@pytest.mark.parametrize("value", NOT_A_FLAG)
def test_the_column_holds_only_zero_or_one(tmp_path, value):
    store = Store(str(tmp_path / "broker.db"))
    stored(store, "job_a")
    with pytest.raises(sqlite3.IntegrityError):
        store._conn.execute("UPDATE jobs SET tools_redacted = ? WHERE id = 'job_a'", (value,))
    assert store.get_job("job_a").tools_redacted is False
    store.close()


@pytest.mark.parametrize("value", ["", b"", b"\x00", "0", 0.0, 2, -1, "no"])
def test_only_the_integer_zero_reads_as_not_rewritten(tmp_path, value):
    store = Store(str(tmp_path / "broker.db"))
    stored(store, "job_a")
    row = dict(store._conn.execute("SELECT * FROM jobs WHERE id = 'job_a'").fetchone())
    store.close()
    assert _job({**row, "tools_redacted": value}).tools_redacted is True
