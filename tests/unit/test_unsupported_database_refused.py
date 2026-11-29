"""A database this release does not open is refused unchanged: a schema version from a
pre-release build, an unknown version, or tables without a version. The refusal comes
before anything writes, so the database file and its -wal file keep every byte, also
when a stop left committed writes in the -wal file."""

from __future__ import annotations

import hashlib
import sqlite3
import subprocess
import sys
import textwrap
from contextlib import closing
from pathlib import Path

import pytest

from deferred_broker.store import Store

FRESH = "Start with a fresh database (a new BROKER_DB_PATH or an empty volume)."


def files(path: Path) -> dict[str, str | None]:
    """SHA-256 of the database and its -wal file; None for a file that does not exist."""
    out: dict[str, str | None] = {}
    for p in (path, path.with_name(path.name + "-wal")):
        out[p.name] = hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None
    return out


def with_versions(path: Path, versions: list[int]) -> None:
    """The schema of this release with ``versions`` recorded, as a pre-release build at
    schema 9 left it (its schema equals the baseline; only the versions differ)."""
    Store(str(path)).close()
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        conn.execute("DELETE FROM schema_version")
        conn.executemany("INSERT INTO schema_version VALUES (?)", [(v,) for v in versions])


def refused(path: Path) -> str:
    before = files(path)
    with pytest.raises(RuntimeError) as info:
        Store(str(path))
    assert files(path) == before
    return str(info.value)


def test_a_pre_release_schema_9_is_refused_unchanged(tmp_path):
    path = tmp_path / "broker.db"
    with_versions(path, list(range(1, 10)))
    message = refused(path)
    assert message == (
        f"Database {path} has schema version 9 from a pre-release build. This release "
        f"does not upgrade pre-release databases. {FRESH}"
    )


def test_an_unknown_newer_version_is_refused_unchanged(tmp_path):
    path = tmp_path / "broker.db"
    with_versions(path, [11])
    message = refused(path)
    assert f"Database {path} has schema version 11" in message
    assert "fresh database" in message


def test_a_mix_of_the_current_and_an_older_version_is_refused(tmp_path):
    path = tmp_path / "broker.db"
    with_versions(path, [9, 10])
    assert "schema version 9 from a pre-release build" in refused(path)


def test_tables_without_a_version_are_refused_unchanged(tmp_path):
    path = tmp_path / "broker.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY)")
        conn.commit()
    message = refused(path)
    assert "has tables but no schema version" in message and FRESH in message
    with closing(sqlite3.connect(path)) as conn:
        names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master")]
    assert names == ["jobs", "sqlite_autoindex_jobs_1"]


def test_an_empty_version_table_is_refused(tmp_path):
    path = tmp_path / "broker.db"
    with_versions(path, [])
    assert "has tables but no schema version" in refused(path)


def test_a_file_that_is_not_a_database_is_refused_unchanged(tmp_path):
    path = tmp_path / "broker.db"
    path.write_bytes(b"not a database " * 100)
    assert FRESH in refused(path)


def test_committed_writes_left_in_the_wal_by_a_stop_stay_there(tmp_path):
    """A pre-release database whose last writes are only in the -wal file: a read-write
    open would copy them into the main file when it closes."""
    path = tmp_path / "broker.db"
    with_versions(path, list(range(1, 10)))
    code = textwrap.dedent(
        f"""
        import os, sqlite3
        conn = sqlite3.connect({str(path)!r}, isolation_level=None)
        conn.execute("PRAGMA wal_autocheckpoint = 0")
        conn.execute("INSERT INTO pending_checkpoint (id, jobs) VALUES (1, 7)")
        os._exit(0)
        """  # noqa: S608
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=tmp_path)  # noqa: S603
    assert files(path)["broker.db-wal"] is not None
    assert "schema version 9" in refused(path)


def test_an_empty_file_gets_the_baseline(tmp_path):
    path = tmp_path / "broker.db"
    path.touch()
    store = Store(str(path))
    assert store.schema_version() == 10
    store.close()


def test_the_current_version_opens(tmp_path):
    path = tmp_path / "broker.db"
    with_versions(path, [10])
    store = Store(str(path))
    assert store.schema_version() == 10
    store.close()
