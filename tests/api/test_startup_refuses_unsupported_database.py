"""The broker does not start on a database this release does not open: the start stops
before anything serves, with one log line that says what to do, exit status 1, and the
database file left as it was."""

from __future__ import annotations

import hashlib
import logging
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from deferred_broker.app import create_app
from deferred_broker.store import Store

MESSAGE = (
    "has schema version 9 from a pre-release build. This release does not upgrade "
    "pre-release databases. Start with a fresh database (a new BROKER_DB_PATH or an "
    "empty volume)."
)


def pre_release(path: Path) -> str:
    """A database at schema version 9, as a pre-release build left it; its digest."""
    Store(str(path)).close()
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        conn.execute("DELETE FROM schema_version")
        conn.executemany("INSERT INTO schema_version VALUES (?)", [(v,) for v in range(1, 10)])
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_the_app_factory_stops_with_one_log_line(make_settings, tmp_path, caplog):
    path = tmp_path / "broker.db"
    digest = pre_release(path)
    settings = make_settings(BROKER_DB_PATH=str(path))
    with caplog.at_level(logging.ERROR), pytest.raises(SystemExit) as info:
        create_app(settings, background=False, configure_logging=False)
    assert info.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert errors == [f"Database {path} {MESSAGE}"]
    assert hashlib.sha256(path.read_bytes()).hexdigest() == digest


def test_the_server_process_exits_non_zero_without_serving(tmp_path):
    path = tmp_path / "broker.db"
    digest = pre_release(path)
    env = {
        "PATH": os.environ.get("PATH", ""),
        "BROKER_API_TOKEN": "test-token-0123456789abcdef",
        "BROKER_DB_PATH": str(path),
    }
    if "PYTHONPATH" in os.environ:
        env["PYTHONPATH"] = os.environ["PYTHONPATH"]
    command = [
        sys.executable,
        "-m",
        "uvicorn",
        "deferred_broker.app:create_app",
        "--factory",
        "--host",
        "127.0.0.1",
        "--port",
        "0",
    ]
    try:
        done = subprocess.run(  # noqa: S603
            command, cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30
        )
    except subprocess.TimeoutExpired as exc:
        raise AssertionError("the broker started serving on a pre-release database") from exc
    output = done.stdout + done.stderr
    assert done.returncode == 1, output
    lines = [line for line in output.splitlines() if "schema version 9" in line]
    assert len(lines) == 1 and MESSAGE in lines[0], output
    assert "Traceback" not in output and "Uvicorn running" not in output
    assert hashlib.sha256(path.read_bytes()).hexdigest() == digest
