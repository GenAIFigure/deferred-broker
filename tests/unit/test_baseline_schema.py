"""An empty database gets the schema of this release in one step, recorded as version 10:
these tables and columns in this order (row mapping reads ``SELECT *``), these indexes,
and nothing else."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

from deferred_broker.store import Store

COLUMNS: dict[str, list[tuple[str, str, int, str | None, int]]] = {
    # name, type, notnull, default, primary key position
    "schema_version": [("version", "INTEGER", 0, None, 0)],
    "jobs": [
        ("id", "TEXT", 0, None, 1),
        ("provider", "TEXT", 1, None, 0),
        ("model", "TEXT", 1, None, 0),
        ("tier", "TEXT", 1, None, 0),
        ("state", "TEXT", 1, None, 0),
        ("created_at", "REAL", 1, None, 0),
        ("updated_at", "REAL", 1, None, 0),
        ("deadline", "REAL", 0, None, 0),
        ("worst_case_finish", "REAL", 1, None, 0),
        ("turns_expected", "INTEGER", 1, None, 0),
        ("max_output_tokens", "INTEGER", 0, None, 0),
        ("instructions", "TEXT", 0, None, 0),
        ("webhook_url", "TEXT", 0, None, 0),
        ("metadata", "TEXT", 1, None, 0),
        ("decision_reason", "TEXT", 1, None, 0),
        ("estimate", "TEXT", 1, None, 0),
        ("continuation_id", "TEXT", 0, None, 0),
        ("last_error", "TEXT", 0, None, 0),
        ("idempotency_key", "TEXT", 0, None, 0),
        ("tools", "TEXT", 0, None, 0),
        ("vendor_options", "TEXT", 0, None, 0),
        ("ledger_counted", "INTEGER", 1, "0", 0),
        ("tools_redacted", "INTEGER", 1, None, 0),
        ("webhook_endpoint", "TEXT", 0, None, 0),
    ],
    "turns": [
        ("id", "INTEGER", 0, None, 1),
        ("job_id", "TEXT", 1, None, 0),
        ("seq", "INTEGER", 1, None, 0),
        ("vendor_id", "TEXT", 0, None, 0),
        ("state", "TEXT", 1, None, 0),
        ("vendor_status", "TEXT", 0, None, 0),
        ("target_hours", "REAL", 1, None, 0),
        ("output_text", "TEXT", 0, None, 0),
        ("tool_calls", "TEXT", 1, "'[]'", 0),
        ("usage", "TEXT", 0, None, 0),
        ("continuation_token", "TEXT", 0, None, 0),
        ("error", "TEXT", 0, None, 0),
        ("submitted_at", "REAL", 1, None, 0),
        ("finished_at", "REAL", 0, None, 0),
        ("next_poll_at", "REAL", 0, None, 0),
        ("poll_attempts", "INTEGER", 1, "0", 0),
        ("overdue", "INTEGER", 1, "0", 0),
        ("updated_at", "REAL", 1, None, 0),
        ("max_output_tokens", "INTEGER", 0, None, 0),
        ("fetch_failures", "INTEGER", 1, "0", 0),
        ("not_found_streak", "INTEGER", 1, "0", 0),
        ("ledgered", "INTEGER", 1, "0", 0),
        ("idempotency_key", "TEXT", 0, None, 0),
        ("after_seq", "INTEGER", 0, None, 0),
        ("request_hash", "TEXT", 0, None, 0),
        ("vendor_tier", "TEXT", 0, None, 0),
        ("usage_basis", "TEXT", 0, None, 0),
        ("refusal", "TEXT", 0, None, 0),
        ("poll_requested_at", "REAL", 0, None, 0),
        # The charge the savings ledger added for the turn, shown by the turn views.
        ("ledger_billing", "TEXT", 0, None, 0),
        ("ledger_standard_usd", "TEXT", 0, None, 0),
        ("ledger_tier_usd", "TEXT", 0, None, 0),
        ("ledger_cost_note", "TEXT", 0, None, 0),
        # An oversize run and stop (poller.py), and how a create without a vendor id
        # that started nothing ended (api.py).
        ("oversize_count", "INTEGER", 1, "0", 0),
        ("oversize_limit", "INTEGER", 0, None, 0),
        ("oversize_stopped", "INTEGER", 1, "0", 0),
        ("create_outcome", "TEXT", 0, None, 0),
    ],
    "deliveries": [
        ("id", "TEXT", 0, None, 1),
        ("job_id", "TEXT", 1, None, 0),
        ("event_type", "TEXT", 1, None, 0),
        ("payload", "TEXT", 1, None, 0),
        ("state", "TEXT", 1, None, 0),
        ("attempts", "INTEGER", 1, "0", 0),
        ("next_attempt_at", "REAL", 1, None, 0),
        ("created_at", "REAL", 1, None, 0),
        ("last_status", "INTEGER", 0, None, 0),
        ("last_error", "TEXT", 0, None, 0),
        ("delivered_at", "REAL", 0, None, 0),
    ],
    "savings_ledger": [
        ("day", "TEXT", 1, None, 1),
        ("provider", "TEXT", 1, None, 2),
        ("tier", "TEXT", 1, None, 3),
        ("model", "TEXT", 1, None, 4),
        ("jobs", "INTEGER", 1, "0", 0),
        ("turns", "INTEGER", 1, "0", 0),
        ("unpriced_turns", "INTEGER", 1, "0", 0),
        ("input_tokens", "INTEGER", 1, "0", 0),
        ("cached_input_tokens", "INTEGER", 1, "0", 0),
        ("output_tokens", "INTEGER", 1, "0", 0),
        ("thinking_tokens", "INTEGER", 1, "0", 0),
        ("tool_use_tokens", "INTEGER", 1, "0", 0),
        ("standard_usd", "TEXT", 1, "'0'", 0),
        ("actual_usd", "TEXT", 1, "'0'", 0),
        ("unconfirmed_turns", "INTEGER", 1, "0", 0),
        ("unbilled_turns", "INTEGER", 1, "0", 0),
        ("unconfirmed_standard_usd", "TEXT", 1, "'0'", 0),
        ("unconfirmed_actual_usd", "TEXT", 1, "'0'", 0),
        ("unknown_amount_turns", "INTEGER", 1, "0", 0),
    ],
    "inbound_deliveries": [
        ("source", "TEXT", 1, None, 1),
        ("webhook_id", "TEXT", 1, None, 2),
        ("expires_at", "REAL", 1, None, 0),
    ],
    "pending_checkpoint": [("id", "INTEGER", 0, None, 1), ("jobs", "INTEGER", 1, None, 0)],
    # Created by SQLite for the AUTOINCREMENT key of turns.
    "sqlite_sequence": [("name", "", 0, None, 0), ("seq", "", 0, None, 0)],
}

# name: (table, unique, partial, columns)
INDEXES: dict[str, tuple[str, int, int, list[str]]] = {
    "turns_due": ("turns", 0, 0, ["state", "next_poll_at"]),
    "turns_vendor": ("turns", 0, 0, ["vendor_id"]),
    "turns_finished": ("turns", 0, 0, ["finished_at"]),
    "turns_unledgered": ("turns", 0, 1, ["finished_at"]),
    "turns_idempotency_key": ("turns", 1, 1, ["job_id", "idempotency_key"]),
    "turns_poll_requested": ("turns", 0, 1, ["poll_requested_at"]),
    "turns_accepted": ("turns", 0, 1, ["job_id", "seq"]),
    "turns_unknown_create": ("turns", 0, 1, ["job_id", "seq"]),
    "turns_oversize_stopped": ("turns", 0, 1, ["id"]),
    "sqlite_autoindex_turns_1": ("turns", 1, 0, ["job_id", "seq"]),
    "jobs_idempotency_key": ("jobs", 1, 0, ["idempotency_key"]),
    "jobs_created": ("jobs", 0, 0, ["created_at", "id"]),
    "jobs_state_created": ("jobs", 0, 0, ["state", "created_at"]),
    "jobs_purge": ("jobs", 0, 0, ["state", "updated_at"]),
    "sqlite_autoindex_jobs_1": ("jobs", 1, 0, ["id"]),
    "deliveries_due": ("deliveries", 0, 0, ["state", "next_attempt_at"]),
    "deliveries_job": ("deliveries", 0, 0, ["job_id"]),
    "sqlite_autoindex_deliveries_1": ("deliveries", 1, 0, ["id"]),
    "sqlite_autoindex_savings_ledger_1": (
        "savings_ledger",
        1,
        0,
        ["day", "provider", "tier", "model"],
    ),
    "inbound_deliveries_expiry": ("inbound_deliveries", 0, 0, ["expires_at"]),
    "sqlite_autoindex_inbound_deliveries_1": (
        "inbound_deliveries",
        1,
        0,
        ["source", "webhook_id"],
    ),
}


def fresh(tmp_path: Path) -> Path:
    path = tmp_path / "broker.db"
    Store(str(path)).close()
    return path


def test_an_empty_database_records_version_10_once(tmp_path):
    path = fresh(tmp_path)
    for _ in range(2):  # a second open changes nothing
        store = Store(str(path))
        assert store.schema_version() == 10
        store.close()
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT version FROM schema_version").fetchall() == [(10,)]
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_the_tables_and_columns_are_the_baseline(tmp_path):
    with closing(sqlite3.connect(fresh(tmp_path))) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert tables == set(COLUMNS)
        for table, expected in COLUMNS.items():
            got = [tuple(r[1:6]) for r in conn.execute(f"PRAGMA table_info({table})")]
            assert got == expected, table
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('view', 'trigger')"
            ).fetchone()[0]
            == 0
        )


def test_the_indexes_and_foreign_keys_are_the_baseline(tmp_path):
    with closing(sqlite3.connect(fresh(tmp_path))) as conn:
        got: dict[str, tuple[str, int, int, list[str]]] = {}
        for table in COLUMNS:
            for _, name, unique, _, partial in conn.execute(f"PRAGMA index_list({table})"):
                columns = [r[2] for r in conn.execute(f"PRAGMA index_info({name})")]
                got[name] = (table, unique, partial, columns)
        assert got == INDEXES
        foreign = {
            table: [(r[2], r[3], r[4]) for r in conn.execute(f"PRAGMA foreign_key_list({table})")]
            for table in ("turns", "deliveries")
        }
        assert foreign == {
            "turns": [("jobs", "job_id", "id")],
            "deliveries": [("jobs", "job_id", "id")],
        }
        # pending_checkpoint holds at most one row.
        sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'pending_checkpoint'"
        ).fetchone()[0]
        assert "CHECK (id = 1)" in sql
        # The tools flag holds the integers 0 and 1 only.
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = 'jobs'").fetchone()[0]
        assert "tools_redacted INTEGER NOT NULL CHECK (tools_redacted IN (0, 1))" in sql
        # A turn is ledgered exactly when it holds the ledger's charge.
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = 'turns'").fetchone()[0]
        assert " ".join(sql.split()).endswith(
            "CHECK ((ledgered = 1 AND ledger_billing IS NOT NULL) "
            "OR (ledgered = 0 AND ledger_billing IS NULL)) )"
        )


def test_a_fresh_database_holds_no_rows_but_its_version(tmp_path):
    with closing(sqlite3.connect(fresh(tmp_path))) as conn:
        for table in COLUMNS:
            if table != "schema_version":
                assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0, table  # noqa: S608
