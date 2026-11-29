"""A database that records schema version 10 but does not have the schema of this release
is refused unchanged, and a database reached through a symbolic link is checked where
SQLite reads it, -wal file included."""

from __future__ import annotations

import gc
import hashlib
import sqlite3
import subprocess
import sys
import textwrap
from collections.abc import Callable
from contextlib import closing
from pathlib import Path

import pytest

from deferred_broker.store import Store

FRESH = "Start with a fresh database (a new BROKER_DB_PATH or an empty volume)."


def digests(path: Path) -> dict[str, str | None]:
    """SHA-256 of the database and its -wal file; None for an absent file. The -shm file
    is the shared-memory index any reader updates, not stored content."""
    out: dict[str, str | None] = {}
    for p in (path, path.with_name(path.name + "-wal")):
        out[p.name] = hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None
    return out


def baseline_then(path: Path, *statements: str) -> None:
    """A database of this release changed by ``statements``, still recording version 10."""
    Store(str(path)).close()
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        for statement in statements:
            conn.execute(statement)


def refused(path: Path, opened: Path | None = None) -> str:
    before = digests(path)
    with pytest.raises(RuntimeError) as info:
        Store(str(opened or path))
    message = str(info.value)
    # A connection left open by the refusal would copy the -wal into the main file when
    # it is collected: collect before comparing.
    del info
    gc.collect()
    assert digests(path) == before
    return message


def test_a_version_marker_beside_an_unrelated_table_is_refused_unchanged(tmp_path):
    path = tmp_path / "broker.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE schema_version (version INTEGER)")
        conn.execute("INSERT INTO schema_version VALUES (10)")
        conn.execute("CREATE TABLE notes (body TEXT)")
        conn.commit()
    message = refused(path)
    assert "does not have the schema of this release" in message and FRESH in message
    assert "missing table" in message and "unknown table notes" in message


@pytest.mark.parametrize(
    ("change", "named"),
    [
        ("ALTER TABLE jobs DROP COLUMN webhook_endpoint", "columns of jobs"),
        ("DROP INDEX jobs_idempotency_key", "indexes of jobs"),
        ("DROP TABLE inbound_deliveries", "missing table inbound_deliveries"),
        ("CREATE TABLE extra (x INTEGER)", "unknown table extra"),
        ("CREATE INDEX turns_extra ON turns (error)", "indexes of turns"),
    ],
)
def test_a_baseline_with_a_changed_shape_is_refused_unchanged(tmp_path, change, named):
    path = tmp_path / "broker.db"
    baseline_then(path, change)
    message = refused(path)
    assert "records schema version 10" in message and named in message


@pytest.mark.parametrize(
    ("change", "named"),
    [
        # Names that look like SQLite's statistics tables but are not.
        ("CREATE TABLE sqliteXstatistics (x INTEGER)", "unknown table sqliteXstatistics"),
        (
            "CREATE TRIGGER sqliteXstat_audit AFTER INSERT ON jobs BEGIN SELECT 1; END",
            "unknown trigger sqliteXstat_audit",
        ),
        (
            "CREATE TRIGGER jobs_audit AFTER DELETE ON turns BEGIN SELECT 1; END",
            "unknown trigger jobs_audit",
        ),
        ("CREATE VIEW recent_jobs AS SELECT id FROM jobs", "unknown view recent_jobs"),
        ("CREATE VIEW sqliteXstat_view AS SELECT id FROM jobs", "unknown view sqliteXstat_view"),
    ],
)
def test_an_unexpected_table_trigger_or_view_is_refused_unchanged(tmp_path, change, named):
    path = tmp_path / "broker.db"
    baseline_then(path, change)
    message = refused(path)
    assert "records schema version 10" in message and named in message


def test_statistics_from_analyze_do_not_count_as_schema(tmp_path):
    path = tmp_path / "broker.db"
    baseline_then(path, "ANALYZE")
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_stat1'"
        ).fetchone()
    Store(str(path)).close()


def test_the_shape_of_this_release_opens(tmp_path):
    path = tmp_path / "broker.db"
    baseline_then(path)
    Store(str(path)).close()


def wal_only(path: Path, write: Callable[[], str]) -> None:
    """A WAL database stopped before its first checkpoint: what ``write`` returns (SQL) is
    committed only in the -wal file."""
    code = textwrap.dedent(
        f"""
        import os, sqlite3
        conn = sqlite3.connect({str(path)!r}, isolation_level=None)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA wal_autocheckpoint = 0")
        conn.executescript({write()!r})
        os._exit(0)
        """
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=path.parent)  # noqa: S603


def test_a_wal_only_schema_behind_a_symbolic_link_is_refused_unchanged(tmp_path):
    target = tmp_path / "data" / "broker.db"
    target.parent.mkdir()
    versions = ";".join(f"INSERT INTO schema_version VALUES ({v})" for v in range(1, 10))  # noqa: S608
    wal_only(target, lambda: f"CREATE TABLE schema_version (version INTEGER);{versions};")
    # The schema is in the -wal file only: the main file alone reads as empty.
    with closing(sqlite3.connect(f"{target.as_uri()}?mode=ro&immutable=1", uri=True)) as main:
        assert main.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    link = tmp_path / "broker-link.db"
    link.symlink_to(target)
    message = refused(target, opened=link)
    assert f"Database {link} has schema version 9 from a pre-release build" in message
    assert not link.with_name(link.name + "-wal").exists()


def test_a_symbolic_link_to_a_database_of_this_release_opens(tmp_path):
    target = tmp_path / "data" / "broker.db"
    target.parent.mkdir()
    Store(str(target)).close()
    link = tmp_path / "broker-link.db"
    link.symlink_to(target)
    store = Store(str(link))
    assert store.schema_version() == 10
    store.close()
