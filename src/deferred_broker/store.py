"""SQLite persistence: the schema, the check that refuses a database this release does
not open, and the repository functions.

All times are stored as Unix seconds (REAL, UTC). No secret is ever written here.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from deferred_broker.logging import get_logger
from deferred_broker.pricing import (
    CONFIRMED,
    UNBILLED,
    USAGE_UNCOUNTED,
    Charge,
    Cost,
    PriceTable,
    charge,
)
from deferred_broker.providers.base import ToolCall, Usage
from deferred_broker.states import (
    ACTIVE,
    FINAL,
    TURN_DONE,
    JobState,
    can_transition,
    transition,
)

log = get_logger(__name__)

# The schema version of this release. An empty database gets SCHEMA, recorded as this
# version; a database at this version opens; any other database is refused unchanged
# (check_database). Builds before this release are pre-release and are not upgraded.
SCHEMA_VERSION = 10

# Created in one transaction on an empty database, in this order. Column order is the
# order the row mappers and INSERT ... VALUES statements rely on.
SCHEMA: tuple[str, ...] = (
    "CREATE TABLE schema_version (version INTEGER)",
    """CREATE TABLE jobs (
        id TEXT PRIMARY KEY,
        provider TEXT NOT NULL,
        model TEXT NOT NULL,
        tier TEXT NOT NULL,
        state TEXT NOT NULL,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL,
        deadline REAL,
        worst_case_finish REAL NOT NULL,
        turns_expected INTEGER NOT NULL,
        max_output_tokens INTEGER,
        instructions TEXT,
        webhook_url TEXT,
        metadata TEXT NOT NULL,
        decision_reason TEXT NOT NULL,
        estimate TEXT NOT NULL,
        continuation_id TEXT,
        last_error TEXT,
        idempotency_key TEXT,
        tools TEXT,
        vendor_options TEXT,
        ledger_counted INTEGER NOT NULL DEFAULT 0,
        tools_redacted INTEGER NOT NULL CHECK (tools_redacted IN (0, 1)),
        webhook_endpoint TEXT
    )""",
    """CREATE TABLE turns (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL REFERENCES jobs(id),
        seq INTEGER NOT NULL,
        vendor_id TEXT,
        state TEXT NOT NULL,
        vendor_status TEXT,
        target_hours REAL NOT NULL,
        output_text TEXT,
        tool_calls TEXT NOT NULL DEFAULT '[]',
        usage TEXT,
        continuation_token TEXT,
        error TEXT,
        submitted_at REAL NOT NULL,
        finished_at REAL,
        next_poll_at REAL,
        poll_attempts INTEGER NOT NULL DEFAULT 0,
        overdue INTEGER NOT NULL DEFAULT 0,
        updated_at REAL NOT NULL,
        max_output_tokens INTEGER,
        fetch_failures INTEGER NOT NULL DEFAULT 0,
        not_found_streak INTEGER NOT NULL DEFAULT 0,
        ledgered INTEGER NOT NULL DEFAULT 0,
        idempotency_key TEXT,
        after_seq INTEGER,
        request_hash TEXT,
        vendor_tier TEXT,
        usage_basis TEXT,
        refusal TEXT,
        poll_requested_at REAL,
        ledger_billing TEXT,
        ledger_standard_usd TEXT,
        ledger_tier_usd TEXT,
        ledger_cost_note TEXT,
        oversize_count INTEGER NOT NULL DEFAULT 0
            CHECK (oversize_count >= 0 AND (oversize_count = 0) = (oversize_limit IS NULL)),
        oversize_limit INTEGER CHECK (oversize_limit > 0),
        oversize_stopped INTEGER NOT NULL DEFAULT 0
            CHECK (oversize_stopped IN (0, 1) AND (oversize_stopped = 0 OR oversize_count > 0)),
        create_outcome TEXT CHECK (
            create_outcome IS NULL
            OR (create_outcome IN ('refused', 'not_sent') AND vendor_id IS NULL)
        ),
        UNIQUE (job_id, seq),
        CHECK ((ledgered = 1 AND ledger_billing IS NOT NULL)
            OR (ledgered = 0 AND ledger_billing IS NULL))
    )""",
    "CREATE INDEX turns_due ON turns (state, next_poll_at)",
    "CREATE INDEX turns_vendor ON turns (vendor_id)",
    """CREATE TABLE deliveries (
        id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL REFERENCES jobs(id),
        event_type TEXT NOT NULL,
        payload TEXT NOT NULL,
        state TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at REAL NOT NULL,
        created_at REAL NOT NULL,
        last_status INTEGER,
        last_error TEXT,
        delivered_at REAL
    )""",
    "CREATE INDEX deliveries_due ON deliveries (state, next_attempt_at)",
    "CREATE UNIQUE INDEX jobs_idempotency_key ON jobs (idempotency_key)",
    # GET /jobs, the deliveries of one job and /savings.
    "CREATE INDEX jobs_created ON jobs (created_at, id)",
    "CREATE INDEX jobs_state_created ON jobs (state, created_at)",
    "CREATE INDEX deliveries_job ON deliveries (job_id)",
    "CREATE INDEX turns_finished ON turns (finished_at)",
    # The savings ledger, so /savings survives the retention purge: one row per UTC day,
    # provider, tier and model; money as exact Decimal strings.
    """CREATE TABLE savings_ledger (
        day TEXT NOT NULL,
        provider TEXT NOT NULL,
        tier TEXT NOT NULL,
        model TEXT NOT NULL,
        jobs INTEGER NOT NULL DEFAULT 0,
        turns INTEGER NOT NULL DEFAULT 0,
        unpriced_turns INTEGER NOT NULL DEFAULT 0,
        input_tokens INTEGER NOT NULL DEFAULT 0,
        cached_input_tokens INTEGER NOT NULL DEFAULT 0,
        output_tokens INTEGER NOT NULL DEFAULT 0,
        thinking_tokens INTEGER NOT NULL DEFAULT 0,
        tool_use_tokens INTEGER NOT NULL DEFAULT 0,
        standard_usd TEXT NOT NULL DEFAULT '0',
        actual_usd TEXT NOT NULL DEFAULT '0',
        unconfirmed_turns INTEGER NOT NULL DEFAULT 0,
        unbilled_turns INTEGER NOT NULL DEFAULT 0,
        unconfirmed_standard_usd TEXT NOT NULL DEFAULT '0',
        unconfirmed_actual_usd TEXT NOT NULL DEFAULT '0',
        unknown_amount_turns INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (day, provider, tier, model)
    )""",
    "CREATE INDEX jobs_purge ON jobs (state, updated_at)",
    "CREATE INDEX turns_unledgered ON turns (finished_at) WHERE ledgered = 0",
    # A follow-up's reservation is unique per job; any number of turns have none.
    """CREATE UNIQUE INDEX turns_idempotency_key ON turns (job_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL""",
    # Verified inbound webhook ids, and a pending WAL checkpoint after a purge.
    """CREATE TABLE inbound_deliveries (
        source TEXT NOT NULL,
        webhook_id TEXT NOT NULL,
        expires_at REAL NOT NULL,
        PRIMARY KEY (source, webhook_id)
    )""",
    "CREATE INDEX inbound_deliveries_expiry ON inbound_deliveries (expires_at)",
    """CREATE TABLE pending_checkpoint (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        jobs INTEGER NOT NULL
    )""",
    # An inbound poll request that no fetch has answered yet, kept with its turn.
    """CREATE INDEX turns_poll_requested ON turns (poll_requested_at)
        WHERE poll_requested_at IS NOT NULL""",
    # A continuation's two lookups, so their cost does not grow with the attempts on
    # record: the newest turn the vendor accepted, and an attempt after it whose create
    # may have started (no vendor id, and not recorded as having started nothing).
    "CREATE INDEX turns_accepted ON turns (job_id, seq) WHERE vendor_id IS NOT NULL",
    """CREATE INDEX turns_unknown_create ON turns (job_id, seq)
        WHERE vendor_id IS NULL AND create_outcome IS NULL""",
    # Turns no longer polled for oversized answers, read at startup.
    "CREATE INDEX turns_oversize_stopped ON turns (id) WHERE oversize_stopped = 1",
)

_FRESH = "Start with a fresh database (a new BROKER_DB_PATH or an empty volume)."


class UnsupportedDatabase(RuntimeError):
    """The database at the configured path is not one this release opens.

    Raised before anything is written to it: the file is left as it was.
    """


def _recorded_versions(conn: sqlite3.Connection) -> list[int] | None:
    """The versions in schema_version; [] for an empty database, None for tables without
    a version."""
    if conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None:
        return []
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
    ).fetchone()
    if row is None:
        return None
    versions = {r[0] for r in conn.execute("SELECT version FROM schema_version")}
    if not versions or not all(isinstance(v, int) for v in versions):
        return None
    return sorted(versions)


def _refusal(path: str, versions: list[int] | None) -> str | None:
    """Why this release does not open a database with ``versions``, or None when it does."""
    if versions == [] or versions == [SCHEMA_VERSION]:
        return None
    if versions is None:
        return (
            f"Database {path} has tables but no schema version, so this broker did not "
            f"create it. This release opens only an empty database or one at schema "
            f"version {SCHEMA_VERSION}. {_FRESH}"
        )
    version = max(v for v in versions if v != SCHEMA_VERSION)
    if 1 <= version < SCHEMA_VERSION:
        return (
            f"Database {path} has schema version {version} from a pre-release build. This "
            f"release does not upgrade pre-release databases. {_FRESH}"
        )
    return (
        f"Database {path} has schema version {version}, which this release does not know "
        f"(it opens version {SCHEMA_VERSION}). Run the release that wrote it, or start "
        f"with a fresh database (a new BROKER_DB_PATH or an empty volume)."
    )


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# A table's shape: its columns (name, type, notnull, default, primary key position), its
# indexes (name, unique, origin, partial, columns), its foreign keys, and the SQL text of
# the table and its indexes, whitespace removed (CHECK constraints are only in the text).
_TableShape = tuple[
    tuple[tuple[Any, ...], ...],
    tuple[tuple[Any, ...], ...],
    tuple[tuple[Any, ...], ...],
    tuple[str, ...],
]


# The statistics tables ANALYZE creates: SQLite's own, not part of the schema. Exempt by
# exact name and type only; any other object, whatever its name, is compared.
_STATISTICS_TABLES = frozenset({"sqlite_stat1", "sqlite_stat2", "sqlite_stat3", "sqlite_stat4"})


def _objects(conn: sqlite3.Connection) -> list[tuple[str, str, str, str]]:
    """Every schema object as (type, name, table, SQL text without whitespace)."""
    return sorted(
        (str(kind), str(name), str(table), "".join((text or "").split()))
        for kind, name, table, text in conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master"
        )
        if not (kind == "table" and name in _STATISTICS_TABLES)
    )


def _shape(conn: sqlite3.Connection) -> dict[str, _TableShape]:
    """The shape of every table, read with PRAGMAs only (no write)."""
    sql: dict[str, list[str]] = {}
    for kind, _, table, text in _objects(conn):
        if kind in ("table", "index"):
            sql.setdefault(table, []).append(text)
    shape: dict[str, _TableShape] = {}
    for table in sorted(sql):
        q = _quoted(table)
        columns = tuple(tuple(r[1:6]) for r in conn.execute(f"PRAGMA table_info({q})"))
        indexes = tuple(
            sorted(
                (
                    name,
                    unique,
                    origin,
                    partial,
                    tuple(c[2] for c in conn.execute(f"PRAGMA index_info({_quoted(name)})")),
                )
                for _, name, unique, origin, partial in conn.execute(f"PRAGMA index_list({q})")
            )
        )
        foreign = tuple(tuple(r[2:5]) for r in conn.execute(f"PRAGMA foreign_key_list({q})"))
        shape[table] = (columns, indexes, foreign, tuple(sorted(sql[table])))
    return shape


def _schema_shape() -> dict[str, _TableShape]:
    """The shape SCHEMA creates, from an in-memory database built from it."""
    with contextlib.closing(sqlite3.connect(":memory:")) as conn:
        for statement in SCHEMA:
            conn.execute(statement)
        return _shape(conn)


def _schema_objects() -> list[tuple[str, str, str, str]]:
    with contextlib.closing(sqlite3.connect(":memory:")) as conn:
        for statement in SCHEMA:
            conn.execute(statement)
        return _objects(conn)


# Derived from SCHEMA itself, so a column, constraint or object added to it is covered.
_EXPECTED_SHAPE = _schema_shape()
_EXPECTED_OBJECTS = _schema_objects()


def _shape_problem(conn: sqlite3.Connection) -> str | None:
    """How the schema differs from SCHEMA (names only, never values), or None."""
    got = _shape(conn)
    missing = sorted(set(_EXPECTED_SHAPE) - set(got))
    unknown = sorted(set(got) - set(_EXPECTED_SHAPE))
    problems = [f"missing table {t}" for t in missing]
    problems += [f"unknown table {t}" for t in unknown]
    # Triggers and views: SCHEMA has none of its own, so every one found is foreign.
    expected = {(kind, name) for kind, name, _, _ in _EXPECTED_OBJECTS}
    problems += [
        f"unknown {kind} {name}"
        for kind, name, _, _ in _objects(conn)
        if kind in ("trigger", "view") and (kind, name) not in expected
    ]
    labels = ("columns", "indexes", "foreign keys", "definition")
    for table in sorted(set(got) & set(_EXPECTED_SHAPE)):
        for label, have, want in zip(labels, got[table], _EXPECTED_SHAPE[table], strict=True):
            if have != want:
                problems.append(f"{label} of {table} differ")
                break
    if not problems and _objects(conn) != _EXPECTED_OBJECTS:
        # Backstop: every object and its SQL text, so nothing escapes by name or type.
        problems.append("schema objects differ")
    return "; ".join(problems) or None


def _problem(path: str, conn: sqlite3.Connection) -> str | None:
    """Why this release does not open the database on ``conn``, or None. Reads only."""
    versions = _recorded_versions(conn)
    refusal = _refusal(path, versions)
    if refusal is not None or versions == []:
        return refusal
    detail = _shape_problem(conn)
    if detail is None:
        return None
    return (
        f"Database {path} records schema version {SCHEMA_VERSION} but does not have the "
        f"schema of this release ({detail}), so this broker did not create it. {_FRESH}"
    )


def check_database(path: str) -> str:
    """Raise ``UnsupportedDatabase`` unless ``path`` is absent, empty, or at SCHEMA_VERSION
    with exactly the tables, columns and indexes of SCHEMA. Returns the path to open.

    The path is resolved once (symbolic links followed): SQLite reads the target and its
    -wal file next to the target, so the -wal check and every later open use the resolved
    path, and the Store opens the returned one.

    Read-only: the file is opened with ``mode=ro``, which never writes to the database
    file, so a refused database keeps every byte. A read-write connection would not: a
    -wal file left by a stop is copied into the database when the last connection
    closes. An existing file is always read, an empty one too: a database created in WAL
    mode keeps its first tables in the -wal file until a checkpoint. Without a -wal or
    -journal file there is nothing outside the main file to read, and it is opened as
    immutable, so SQLite does not create the -wal and -shm files either. Nothing is
    created for an absent path; ``:memory:`` is always empty.
    """
    if path == ":memory:":
        return path
    file = Path(path).resolve()
    if not file.exists():
        return str(file)
    sidecars = (file.with_name(file.name + suffix) for suffix in ("-wal", "-journal"))
    mode = "mode=ro" if any(p.exists() for p in sidecars) else "mode=ro&immutable=1"
    try:
        conn = sqlite3.connect(f"{file.as_uri()}?{mode}", uri=True)
    except sqlite3.Error as exc:
        raise UnsupportedDatabase(f"Database {path} cannot be opened ({exc}). {_FRESH}") from exc
    try:
        problem = _problem(path, conn)
    except sqlite3.Error as exc:
        raise UnsupportedDatabase(
            f"Database {path} cannot be read as a SQLite database ({exc}). {_FRESH}"
        ) from exc
    finally:
        conn.close()
    if problem is not None:
        raise UnsupportedDatabase(problem)
    return str(file)


# Verified inbound webhook ids kept at most. Pruning by expiry bounds the table by the
# delivery rate; this bounds it under a flood of distinct valid ids. The oldest ids go
# first: a replay of an evicted id only asks for one more fetch, because job state
# always comes from the vendor.
INBOUND_IDS_MAX = 10_000

# The final states a purge looks at, in a fixed order.
PURGE_STATES: tuple[str, ...] = tuple(sorted(s.value for s in FINAL))
_TURN_DONE_VALUES: tuple[str, ...] = tuple(sorted(s.value for s in TURN_DONE))

# Purge candidates of one final state, oldest first. A completed job can still be
# continued: a follow-up turn in submitting or an active state keeps the job, so a
# vendor call never loses its record; a pending webhook delivery keeps it as well.
PURGE_SELECT = f"""SELECT j.id FROM jobs j
    WHERE j.state = ? AND j.updated_at < ?
    AND NOT EXISTS (SELECT 1 FROM deliveries d
                    WHERE d.job_id = j.id AND d.state = 'pending')
    AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id
                    AND t.state NOT IN ({",".join("?" for _ in _TURN_DONE_VALUES)}))
    ORDER BY j.updated_at"""  # noqa: S608


def purge_select_params(state: str, cutoff: float) -> tuple[Any, ...]:
    """Parameters for ``PURGE_SELECT``."""
    return (state, cutoff, *_TURN_DONE_VALUES)


@dataclass
class Job:
    id: str
    provider: str
    model: str
    tier: str
    state: JobState
    created_at: float
    updated_at: float
    deadline: float | None
    worst_case_finish: float
    turns_expected: int
    max_output_tokens: int | None
    instructions: str | None
    webhook_url: str | None
    metadata: dict[str, str]
    decision_reason: str
    estimate: dict[str, Any]
    continuation_id: str | None
    last_error: str | None
    idempotency_key: str | None = None
    # Vendor tool declarations and allowlisted request fields, sent on every turn.
    tools: list[dict[str, Any]] | None = None
    vendor_options: dict[str, Any] | None = None
    # True when the stored tools are not what the caller declared (credentials removed),
    # so they are never sent again. Submit refuses credential-bearing tools and stores
    # False; no path of this release marks a row, and a marked one is refused at
    # /continue rather than sent (fail closed).
    tools_redacted: bool = False
    # The BROKER_WEBHOOK_ENDPOINTS prefix the webhook_url matched at submit. Deliveries
    # are signed with that registration's current keys, or not sent once it is gone.
    webhook_endpoint: str | None = None


@dataclass
class JobHead:
    """The job columns GET /jobs shows. No tools, vendor options, estimate or input."""

    id: str
    provider: str
    model: str
    tier: str
    state: JobState
    created_at: float
    updated_at: float
    deadline: float | None
    metadata: dict[str, str]
    last_error: str | None
    idempotency_key: str | None


# Columns of jobs that make a JobHead.
_JOB_HEAD_COLUMNS = (
    "j.id, j.provider, j.model, j.tier, j.state, j.created_at, j.updated_at, j.deadline, "
    "j.metadata, j.last_error, j.idempotency_key"
)


@dataclass
class Turn:
    id: int
    job_id: str
    seq: int
    vendor_id: str | None
    state: JobState
    vendor_status: str | None
    target_hours: float
    output_text: str | None
    tool_calls: list[ToolCall]
    usage: Usage | None
    continuation_token: str | None
    error: str | None
    submitted_at: float
    finished_at: float | None
    next_poll_at: float | None
    poll_attempts: int
    overdue: bool
    updated_at: float
    max_output_tokens: int | None = None
    fetch_failures: int = 0  # consecutive failed fetches
    not_found_streak: int = 0  # consecutive vendor 404 answers
    # A follow-up's reservation: the caller's Idempotency-Key, the seq of the turn the
    # caller continued after, and a digest of the /continue request (see api.py).
    idempotency_key: str | None = None
    after_seq: int | None = None
    request_hash: str | None = None
    # Usage provenance: the service tier the vendor named, where the usage came from
    # (pricing.USAGE_*; None while the turn has neither usage nor an outcome; every
    # finished turn has one), and a refusal explanation from the model.
    vendor_tier: str | None = None
    usage_basis: str | None = None
    refusal: str | None = None
    # The billing class and cost the savings ledger added for this turn when it
    # finished (turns.ledger_*), so the views show what /savings counted, whatever
    # price table is loaded later. None until the turn is ledgered.
    charge: Charge | None = None
    # Oversized fetch answers in a row and the limit they were read with (None without
    # such a run); ``oversize_stopped``: the run stopped scheduling the turn (poller.py,
    # OVERSIZE_STOP_AFTER). Kept apart from ``error``, which only shows it.
    oversize_count: int = 0
    oversize_limit: int | None = None
    oversize_stopped: bool = False
    # A create without a vendor id that provably started nothing: "refused" (a definite
    # vendor refusal) or "not_sent" (never sent). None for every other turn, so a
    # failed create without this record counts as one whose outcome is unknown.
    create_outcome: str | None = None


@dataclass
class Delivery:
    id: str
    job_id: str
    event_type: str
    payload: str
    state: str  # pending | delivered | failed
    attempts: int
    next_attempt_at: float
    created_at: float
    last_status: int | None
    last_error: str | None
    delivered_at: float | None


@dataclass
class DeliveryHead:
    """A delivery as job detail shows it: without its payload."""

    id: str
    event_type: str
    state: str
    attempts: int
    created_at: float
    last_status: int | None
    last_error: str | None
    delivered_at: float | None


# Columns of deliveries that make a DeliveryHead.
_DELIVERY_HEAD_COLUMNS = (
    "id, event_type, state, attempts, created_at, last_status, last_error, delivered_at"
)


@dataclass
class TurnStats:
    """Figures over all turns of one job, read without loading the turns."""

    count: int
    overdue: bool  # the latest turn is overdue
    last_finished_at: float | None  # of the turns the vendor accepted


@dataclass
class JobSummary:
    """A job with the turn figures that GET /jobs shows, read in one query."""

    job: JobHead
    turns: int
    overdue: bool  # the latest turn is overdue
    last_finished_at: float | None


@dataclass
class BilledTurn:
    """The columns /savings needs from one turn with usage."""

    job_id: str
    provider: str
    model: str
    tier: str
    usage: Usage
    finished_at: float
    usage_basis: str | None = None
    vendor_tier: str | None = None


@dataclass
class LedgerEntry:
    """One savings ledger row: the billed turns of one UTC day, provider, tier and model.

    Costs were computed with the price in force when each turn finished and stay frozen.
    """

    day: str  # YYYY-MM-DD, UTC
    provider: str
    tier: str
    model: str
    jobs: int  # jobs whose first billed turn finished on this day
    turns: int
    unpriced_turns: int
    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    thinking_tokens: int
    tool_use_tokens: int
    standard_usd: Decimal
    actual_usd: Decimal
    # Turns kept out of the fields above: usage not confirmed by a
    # terminal response at the priced vendor tier, with its money apart, and turns the
    # vendor documents as not billed. The unconfirmed money is a partial sum of
    # estimates at the requested tier's prices (whatever tier the vendor named), not a
    # bound and not savings; /savings shows it as partial_estimate_*.
    unconfirmed_turns: int = 0
    unbilled_turns: int = 0
    unconfirmed_standard_usd: Decimal = Decimal(0)
    unconfirmed_actual_usd: Decimal = Decimal(0)
    # Of unconfirmed_turns, those whose amount is unknown (no token counts, or no
    # price). The unconfirmed money above sums the known amounts only.
    unknown_amount_turns: int = 0


def utc_day(ts: float) -> str:
    """The UTC calendar day of a Unix time, as the ledger stores it."""
    return datetime.fromtimestamp(ts, UTC).date().isoformat()


def deadline_missed(job: Job, turns: list[Turn], now: float) -> bool:
    """True when the caller's deadline has passed before the job reached a final state.

    A job that waits for the caller (``requires_action``, ``requires_continuation``)
    is judged by its last finished turn, because the broker cannot speed up the caller.
    """
    # Only turns the vendor accepted: a refused or interrupted follow-up attempt says
    # nothing about how fast the vendor worked.
    finished = [t.finished_at for t in turns if t.finished_at is not None and t.vendor_id]
    return deadline_missed_by(job, max(finished) if finished else None, now)


def deadline_missed_by(job: Job | JobHead, last_finished_at: float | None, now: float) -> bool:
    """``deadline_missed`` from the latest ``finished_at`` of the job's turns."""
    if job.deadline is None:
        return False
    if job.state in TURN_DONE:
        return last_finished_at is not None and last_finished_at > job.deadline
    return now > job.deadline


def _json_or_none(value: Any) -> str | None:
    return json.dumps(value) if value is not None else None


def _job(row: sqlite3.Row) -> Job:
    return Job(
        id=row["id"],
        provider=row["provider"],
        model=row["model"],
        tier=row["tier"],
        state=JobState(row["state"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        deadline=row["deadline"],
        worst_case_finish=row["worst_case_finish"],
        turns_expected=row["turns_expected"],
        max_output_tokens=row["max_output_tokens"],
        instructions=row["instructions"],
        webhook_url=row["webhook_url"],
        metadata=json.loads(row["metadata"]),
        decision_reason=row["decision_reason"],
        estimate=json.loads(row["estimate"]),
        continuation_id=row["continuation_id"],
        last_error=row["last_error"],
        idempotency_key=row["idempotency_key"],
        tools=json.loads(row["tools"]) if row["tools"] else None,
        vendor_options=json.loads(row["vendor_options"]) if row["vendor_options"] else None,
        # Only the integer 0 means the tools are as declared. The column holds 0 or 1
        # (NOT NULL, CHECK); anything else read anyway (NULL, empty text or blob, 0.0)
        # counts as rewritten, so the tools are never resent (fail closed).
        tools_redacted=not (type(row["tools_redacted"]) is int and row["tools_redacted"] == 0),
        webhook_endpoint=row["webhook_endpoint"],
    )


def _job_head(row: sqlite3.Row) -> JobHead:
    return JobHead(
        id=row["id"],
        provider=row["provider"],
        model=row["model"],
        tier=row["tier"],
        state=JobState(row["state"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        deadline=row["deadline"],
        metadata=json.loads(row["metadata"]),
        last_error=row["last_error"],
        idempotency_key=row["idempotency_key"],
    )


def _turn(row: sqlite3.Row) -> Turn:
    usage = json.loads(row["usage"]) if row["usage"] else None
    return Turn(
        id=row["id"],
        job_id=row["job_id"],
        seq=row["seq"],
        vendor_id=row["vendor_id"],
        state=JobState(row["state"]),
        vendor_status=row["vendor_status"],
        target_hours=row["target_hours"],
        output_text=row["output_text"],
        tool_calls=[ToolCall(**c) for c in json.loads(row["tool_calls"])],
        usage=Usage(**usage) if usage is not None else None,
        continuation_token=row["continuation_token"],
        error=row["error"],
        submitted_at=row["submitted_at"],
        finished_at=row["finished_at"],
        next_poll_at=row["next_poll_at"],
        poll_attempts=row["poll_attempts"],
        overdue=bool(row["overdue"]),
        updated_at=row["updated_at"],
        max_output_tokens=row["max_output_tokens"],
        fetch_failures=row["fetch_failures"],
        not_found_streak=row["not_found_streak"],
        idempotency_key=row["idempotency_key"],
        after_seq=row["after_seq"],
        request_hash=row["request_hash"],
        vendor_tier=row["vendor_tier"],
        usage_basis=row["usage_basis"],
        refusal=row["refusal"],
        charge=_stored_charge(row),
        oversize_count=row["oversize_count"],
        oversize_limit=row["oversize_limit"],
        oversize_stopped=bool(row["oversize_stopped"]),
        create_outcome=row["create_outcome"],
    )


def _stored_charge(row: sqlite3.Row) -> Charge | None:
    """The charge ``Store._ledger_turn`` recorded on the turn, or None before that.

    Only a row whose ``ledgered`` flag and ``ledger_billing`` agree has one: a charge on
    a row not marked ledgered was never counted as recorded, so it is not shown either.
    """
    if row["ledger_billing"] is None or row["ledgered"] != 1:
        return None
    standard, tier = row["ledger_standard_usd"], row["ledger_tier_usd"]
    cost = Cost(
        None if standard is None else Decimal(standard),
        None if tier is None else Decimal(tier),
        row["ledger_cost_note"],
    )
    return Charge(row["ledger_billing"], cost)


def _delivery(row: sqlite3.Row) -> Delivery:
    return Delivery(**{k: row[k] for k in row.keys()})  # noqa: SIM118


class Store:
    """Thin repository over one SQLite connection, safe to share in one process."""

    def __init__(self, path: str, prices: PriceTable | None = None) -> None:
        # Before anything that writes (the WAL switch included): a database this release
        # does not open is refused with every byte as it was. The resolved path is the
        # one checked, so it is the one opened.
        target = check_database(path)
        if target != ":memory:":
            Path(target).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(target, check_same_thread=False, isolation_level=None)
        # Until the schema check below passes, closing must not checkpoint: a refused
        # database's -wal file would be copied into its main file.
        self._conn.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._tx_depth = 0
        # Prices for the savings ledger: each billed turn is priced once, when it finishes.
        self._prices = prices if prices is not None else PriceTable.load_default()
        self._conn.execute("PRAGMA foreign_keys = ON")
        # secure_delete makes SQLite zero the bytes a delete frees, on the page that held
        # the row and on pages it moves to the freelist, so purged content is not left
        # in free space. Those zeroed pages are new page versions: in WAL mode they are
        # written to the -wal file, the main file keeps the old page until a checkpoint
        # copies the new one over it, and older -wal frames keep it until the log is
        # reset. A retention run that deleted jobs therefore ends with
        # checkpoint_truncate(). Copies outside these files (backups, file system
        # snapshots, disk blocks the file system already released) are not reached.
        self._conn.execute("PRAGMA secure_delete = ON")
        try:
            self._create_schema(path)
        except BaseException:
            self._conn.close()
            raise
        self._conn.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, False)
        # After the schema check, which writes nothing to a database it refuses.
        if target != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        """Run the enclosed store calls as one SQLite transaction.

        Nested use joins the outer transaction. Never ``await`` inside the block:
        the lock is re-entrant per thread, so another coroutine on the event loop
        would join the open transaction.
        """
        with self._lock:
            if self._tx_depth:
                self._tx_depth += 1
                try:
                    yield
                finally:
                    self._tx_depth -= 1
                return
            self._conn.execute("BEGIN IMMEDIATE")
            self._tx_depth = 1
            try:
                yield
            except BaseException:
                self._tx_depth = 0
                self._conn.execute("ROLLBACK")
                raise
            self._tx_depth = 0
            self._conn.execute("COMMIT")

    # Schema

    def schema_version(self) -> int:
        """The schema version recorded in the database."""
        with self._lock:
            row = self._conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
            return int(row[0] or 0)

    def _create_schema(self, path: str) -> None:
        """Create SCHEMA on an empty database, or check that it is at SCHEMA_VERSION.

        Checked again on this connection inside the write transaction, so a database that
        changed after check_database is still refused, and two starts on one empty file
        never both create the schema.
        """
        with self.transaction():
            problem = _problem(path, self._conn)
            if problem is not None:
                raise UnsupportedDatabase(problem)
            if self._conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None:
                for statement in SCHEMA:
                    self._conn.execute(statement)
                self._conn.execute("INSERT INTO schema_version VALUES (?)", (SCHEMA_VERSION,))

    def ping(self) -> bool:
        try:
            with self._lock:
                self._conn.execute("SELECT 1").fetchone()
            return True
        except sqlite3.Error:
            return False

    # Jobs

    def insert_job(self, job: Job) -> None:
        with self._lock:
            self._conn.execute(
                """INSERT INTO jobs (
                    id, provider, model, tier, state, created_at, updated_at,
                    deadline, worst_case_finish, turns_expected, max_output_tokens,
                    instructions, webhook_url, metadata, decision_reason, estimate,
                    continuation_id, last_error, idempotency_key, tools, vendor_options,
                    tools_redacted, webhook_endpoint)
                VALUES (
                    :id, :provider, :model, :tier, :state, :created_at, :updated_at,
                    :deadline, :worst_case_finish, :turns_expected, :max_output_tokens,
                    :instructions, :webhook_url, :metadata, :decision_reason, :estimate,
                    :continuation_id, :last_error, :idempotency_key, :tools, :vendor_options,
                    :tools_redacted, :webhook_endpoint)""",
                {
                    **asdict(job),
                    "state": job.state.value,
                    "metadata": json.dumps(job.metadata),
                    "estimate": json.dumps(job.estimate),
                    "tools": _json_or_none(job.tools),
                    "vendor_options": _json_or_none(job.vendor_options),
                    # Submit refuses credential-bearing tools, so a new row is checked.
                    "tools_redacted": int(job.tools_redacted),
                },
            )

    def get_job(self, job_id: str) -> Job | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return _job(row) if row else None

    def get_job_by_idempotency_key(self, key: str) -> Job | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE idempotency_key = ?", (key,)
            ).fetchone()
        return _job(row) if row else None

    def release_idempotency_key(self, job_id: str) -> None:
        """Unbind the job's key, so a retry with the same key submits again."""
        with self._lock:
            self._conn.execute("UPDATE jobs SET idempotency_key = NULL WHERE id = ?", (job_id,))

    def list_jobs(
        self,
        *,
        states: list[JobState] | None = None,
        provider: str | None = None,
        created_after: float | None = None,
        created_before: float | None = None,
        after: tuple[float, str] | None = None,
        limit: int = 50,
    ) -> list[JobSummary]:
        """Jobs newest first, keyset-paged on ``(created_at, id)``.

        ``created_after`` is inclusive, ``created_before`` exclusive. ``after`` is the
        ``(created_at, id)`` of the last job of the previous page.
        """
        where: list[str] = []
        params: list[Any] = []
        if states:
            where.append(f"j.state IN ({','.join('?' for _ in states)})")
            params.extend(s.value for s in states)
        if provider is not None:
            where.append("j.provider = ?")
            params.append(provider)
        if created_after is not None:
            where.append("j.created_at >= ?")
            params.append(created_after)
        if created_before is not None:
            where.append("j.created_at < ?")
            params.append(created_before)
        if after is not None:
            where.append("(j.created_at < ? OR (j.created_at = ? AND j.id < ?))")
            params.extend((after[0], after[0], after[1]))
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        with self._lock:
            rows = self._conn.execute(
                # Only the columns the summary shows: tools, vendor options, the
                # estimate and the instructions can be large and are not decoded here.
                f"""SELECT {_JOB_HEAD_COLUMNS},
                    (SELECT COUNT(*) FROM turns t WHERE t.job_id = j.id) AS turn_count,
                    (SELECT t.overdue FROM turns t WHERE t.job_id = j.id
                     ORDER BY t.seq DESC LIMIT 1) AS last_overdue,
                    (SELECT MAX(t.finished_at) FROM turns t
                     WHERE t.job_id = j.id AND t.vendor_id IS NOT NULL)
                     AS last_finished_at
                    FROM jobs j {clause}
                    ORDER BY j.created_at DESC, j.id DESC LIMIT ?""",  # noqa: S608
                (*params, limit),
            ).fetchall()
        return [
            JobSummary(
                job=_job_head(r),
                turns=int(r["turn_count"]),
                overdue=bool(r["last_overdue"]),
                last_finished_at=r["last_finished_at"],
            )
            for r in rows
        ]

    def set_job_error(self, job_id: str, last_error: str | None, now: float) -> None:
        """Record or clear ``last_error`` without a state change."""
        with self._lock:
            self._conn.execute(
                "UPDATE jobs SET last_error = ?, updated_at = ? WHERE id = ?",
                (last_error, now, job_id),
            )

    def fail_stale_submitting(
        self,
        now: float,
        error: str,
        followup_error: str,
        *,
        older_than: float | None = None,
        on_job_failed: Callable[[Job], object] | None = None,
    ) -> int:
        """Mark jobs and turns left in ``submitting`` as failed.

        Every such row counts unless ``older_than`` is given; the broker calls this
        at startup only, when no submit of this process can be in flight.
        A first turn in ``submitting`` fails its job. A follow-up turn in ``submitting``
        (from ``/continue``) fails only that turn: the job keeps its state, so the
        caller can decide whether to continue again, and ``last_error`` says why.
        ``on_job_failed`` is called with each job this moves to ``failed``, inside the
        same transaction, so the caller can queue the ``job.failed`` webhook with it: a
        stop leaves the failed job and its event both or neither, and a later start finds
        no job in ``submitting`` and queues nothing again.
        Each failed turn is added to the savings ledger in the same transaction.
        Returns the number of jobs touched.
        """
        submitting, failed = JobState.SUBMITTING.value, JobState.FAILED.value
        # No age limit means every row: compare with +inf.
        before = float("inf") if older_than is None else older_than
        with self.transaction():
            failing = [
                str(r["id"])
                for r in self._conn.execute(
                    """SELECT id FROM jobs WHERE state = ? AND created_at < ?
                       ORDER BY created_at, id""",
                    (submitting, before),
                ).fetchall()
            ]
            cur = self._conn.execute(
                """UPDATE jobs SET state = ?, updated_at = ?, last_error = ?
                   WHERE state = ? AND created_at < ?""",
                (failed, now, error, submitting, before),
            )
            jobs = cur.rowcount
            cur = self._conn.execute(
                """UPDATE jobs SET updated_at = ?, last_error = ?
                   WHERE state != ? AND id IN (
                       SELECT job_id FROM turns
                       WHERE state = ? AND submitted_at < ? AND seq > 1)""",
                (now, followup_error, submitting, submitting, before),
            )
            jobs += cur.rowcount
            stale_turns = [
                int(r["id"])
                for r in self._conn.execute(
                    "SELECT id FROM turns WHERE state = ? AND submitted_at < ? ORDER BY id",
                    (submitting, before),
                ).fetchall()
            ]
            # The create's outcome is unknown: the vendor may have started and billed
            # the turn, so its token counts are unknown (an unconfirmed turn without
            # money), as for a create interrupted while the process runs.
            self._conn.execute(
                """UPDATE turns SET state = ?, error = ?, finished_at = ?, updated_at = ?,
                       usage_basis = COALESCE(usage_basis, ?)
                   WHERE state = ? AND submitted_at < ?""",
                (failed, error, now, now, USAGE_UNCOUNTED, submitting, before),
            )
            # Ledgered with the failure, so /savings counts the turn from this start.
            for turn_id in stale_turns:
                self._ledger_turn(turn_id)
            if on_job_failed is not None:
                for job_id in failing:
                    job = self.get_job(job_id)
                    if job is not None and job.state is JobState.FAILED:
                        on_job_failed(job)
        return jobs

    def mirror_finished_turns(self, now: float) -> list[tuple[Job, Turn]]:
        """Copy a finished turn's state onto a job that a stop left active.

        Finds jobs in an active state (queued, in_progress, cancelling) whose newest
        turn with a vendor id is already done, and moves each job to that turn's
        state with the turn's error, where the transition table allows it. Returns
        the moved jobs with their turns, so the caller can queue the webhooks.
        """
        active = [s.value for s in ACTIVE]
        done = [s.value for s in TURN_DONE]
        moved: list[tuple[Job, Turn]] = []
        with self.transaction():
            rows = self._conn.execute(
                f"""SELECT t.* FROM turns t JOIN jobs j ON j.id = t.job_id
                    WHERE j.state IN ({",".join("?" for _ in active)})
                    AND t.state IN ({",".join("?" for _ in done)})
                    AND t.seq = (SELECT MAX(seq) FROM turns
                                 WHERE job_id = t.job_id AND vendor_id IS NOT NULL)
                    ORDER BY t.job_id""",  # noqa: S608
                (*active, *done),
            ).fetchall()
            for row in rows:
                turn = _turn(row)
                job = self.get_job(turn.job_id)
                if job is None or not can_transition(job.state, turn.state):
                    continue
                moved.append((self.set_job_state(job.id, turn.state, now, turn.error), turn))
        return moved

    def set_job_state(
        self, job_id: str, new: JobState, now: float, last_error: str | None = None
    ) -> Job:
        """Move a job to ``new``; raises ``IllegalTransition`` on an illegal move."""
        with self._lock:
            job = self.get_job(job_id)
            if job is None:
                raise KeyError(job_id)
            if job.state != new:
                transition(job.state, new)
            self._conn.execute(
                "UPDATE jobs SET state = ?, updated_at = ?, last_error = ? WHERE id = ?",
                (new.value, now, last_error, job_id),
            )
            job.state, job.updated_at, job.last_error = new, now, last_error
            return job

    # Turns

    def insert_turn(
        self,
        job_id: str,
        seq: int,
        target_hours: float,
        now: float,
        state: JobState = JobState.QUEUED,
        max_output_tokens: int | None = None,
        *,
        idempotency_key: str | None = None,
        after_seq: int | None = None,
        request_hash: str | None = None,
    ) -> Turn:
        with self._lock:
            cur = self._conn.execute(
                """INSERT INTO turns (job_id, seq, state, target_hours, submitted_at,
                   updated_at, max_output_tokens, idempotency_key, after_seq, request_hash)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    job_id,
                    seq,
                    state.value,
                    target_hours,
                    now,
                    now,
                    max_output_tokens,
                    idempotency_key,
                    after_seq,
                    request_hash,
                ),
            )
            turn = self.get_turn(int(cur.lastrowid or 0))
            assert turn is not None
            return turn

    def turn_by_idempotency_key(self, job_id: str, key: str) -> Turn | None:
        """The follow-up turn that a /continue with this Idempotency-Key reserved."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM turns WHERE job_id = ? AND idempotency_key = ?", (job_id, key)
            ).fetchone()
        return _turn(row) if row else None

    def get_turn(self, turn_id: int) -> Turn | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM turns WHERE id = ?", (turn_id,)).fetchone()
        return _turn(row) if row else None

    def turns_for_job(self, job_id: str) -> list[Turn]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM turns WHERE job_id = ? ORDER BY seq", (job_id,)
            ).fetchall()
        return [_turn(r) for r in rows]

    def latest_turn(self, job_id: str) -> Turn | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM turns WHERE job_id = ? ORDER BY seq DESC LIMIT 1", (job_id,)
            ).fetchone()
        return _turn(row) if row else None

    def turn_stats(self, job_id: str) -> TurnStats:
        """Count, latest overdue flag and last vendor finish, as ``deadline_missed`` uses."""
        with self._lock:
            row = self._conn.execute(
                """SELECT
                    (SELECT COUNT(*) FROM turns WHERE job_id = :j) AS turn_count,
                    (SELECT overdue FROM turns WHERE job_id = :j
                     ORDER BY seq DESC LIMIT 1) AS last_overdue,
                    (SELECT MAX(finished_at) FROM turns
                     WHERE job_id = :j AND vendor_id IS NOT NULL) AS last_finished_at""",
                {"j": job_id},
            ).fetchone()
        return TurnStats(
            count=int(row["turn_count"]),
            overdue=bool(row["last_overdue"]),
            last_finished_at=row["last_finished_at"],
        )

    def recent_turns(self, job_id: str, limit: int) -> list[Turn]:
        """The latest ``limit`` turns of a job, oldest first."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM turns WHERE job_id = ? ORDER BY seq DESC LIMIT ?",
                (job_id, limit),
            ).fetchall()
        return [_turn(r) for r in reversed(rows)]

    def turns_after(self, job_id: str, after_seq: int, limit: int) -> list[Turn]:
        """Up to ``limit`` turns with a seq above ``after_seq``, oldest first."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM turns WHERE job_id = ? AND seq > ? ORDER BY seq LIMIT ?",
                (job_id, after_seq, limit),
            ).fetchall()
        return [_turn(r) for r in rows]

    def latest_vendor_turn(self, job_id: str) -> Turn | None:
        """The newest turn the vendor accepted; skips follow-ups that never got a vendor id.

        One lookup in ``turns_accepted``, however many failed attempts follow that turn.
        """
        with self._lock:
            row = self._conn.execute(
                """SELECT * FROM turns INDEXED BY turns_accepted
                   WHERE job_id = ? AND vendor_id IS NOT NULL
                   ORDER BY seq DESC LIMIT 1""",
                (job_id,),
            ).fetchone()
        return _turn(row) if row else None

    def first_unknown_create_after(self, job_id: str, after_seq: int) -> Turn | None:
        """The first turn after ``after_seq`` without a vendor id whose create may have
        started: one not recorded as refused or never sent (``create_outcome``).

        One lookup in ``turns_unknown_create``: only such turns are in that index, so the
        cost does not grow with the refused or unsent attempts on record.
        """
        with self._lock:
            row = self._conn.execute(
                """SELECT * FROM turns INDEXED BY turns_unknown_create
                   WHERE job_id = ? AND seq > ? AND vendor_id IS NULL
                   AND create_outcome IS NULL
                   ORDER BY seq LIMIT 1""",
                (job_id, after_seq),
            ).fetchone()
        return _turn(row) if row else None

    def find_turn_by_vendor_id(self, provider: str, vendor_id: str) -> Turn | None:
        with self._lock:
            row = self._conn.execute(
                """SELECT t.* FROM turns t JOIN jobs j ON j.id = t.job_id
                   WHERE j.provider = ? AND t.vendor_id = ?""",
                (provider, vendor_id),
            ).fetchone()
        return _turn(row) if row else None

    def update_turn(self, turn_id: int, **fields: Any) -> None:
        """Update named turn columns. A state change is checked against the table.

        When the update leaves the turn with usage and ``finished_at`` (billed), the
        turn is added to the savings ledger in the same transaction, exactly once.
        """
        allowed = {
            "vendor_id",
            "state",
            "vendor_status",
            "output_text",
            "tool_calls",
            "usage",
            "continuation_token",
            "error",
            "finished_at",
            "next_poll_at",
            "poll_attempts",
            "overdue",
            "updated_at",
            "fetch_failures",
            "not_found_streak",
            "vendor_tier",
            "usage_basis",
            "refusal",
            "oversize_count",
            "oversize_limit",
            "oversize_stopped",
            "create_outcome",
        }
        unknown = set(fields) - allowed
        if unknown:
            raise ValueError(f"unknown turn fields: {sorted(unknown)}")
        # One transaction: the turn update that makes a turn billed and its ledger entry
        # commit together, so a stop leaves both or neither.
        with self.transaction():
            if "state" in fields:
                current = self.get_turn(turn_id)
                if current is None:
                    raise KeyError(turn_id)
                if current.state != fields["state"]:
                    transition(current.state, fields["state"])
            values: dict[str, Any] = {}
            for key, value in fields.items():
                if key == "state":
                    value = JobState(value).value
                elif key == "tool_calls":
                    value = json.dumps([asdict(c) for c in value])
                elif key == "usage":
                    value = json.dumps(asdict(value)) if value is not None else None
                elif key in ("overdue", "oversize_stopped"):
                    value = int(bool(value))
                values[key] = value
            assignments = ", ".join(f"{k} = :{k}" for k in values)
            self._conn.execute(
                f"UPDATE turns SET {assignments} WHERE id = :turn_id",  # noqa: S608
                {**values, "turn_id": turn_id},
            )
            if fields.get("finished_at") is not None:
                # A turn that ends without usage and without the adapter's statement
                # has unknown token counts, so a finished turn never has a NULL basis.
                self._conn.execute(
                    """UPDATE turns SET usage_basis = ? WHERE id = ?
                       AND usage IS NULL AND usage_basis IS NULL""",
                    (USAGE_UNCOUNTED, turn_id),
                )
            if "usage" in fields or "finished_at" in fields:
                self._ledger_turn(turn_id)

    def due_turns(
        self, now: float, limit: int, *, exclude: frozenset[int] | set[int] = frozenset()
    ) -> list[Turn]:
        """Active turns whose poll is due, oldest due first, without the ``exclude`` ids.

        The poller passes the turns it is fetching already (at most
        ``poll_concurrency``), so a turn is never fetched twice at once.
        """
        states = [s.value for s in ACTIVE]
        marks = ",".join("?" for _ in states)
        skip = sorted(exclude)
        not_in = f"AND id NOT IN ({','.join('?' for _ in skip)})" if skip else ""
        with self._lock:
            rows = self._conn.execute(
                f"""SELECT * FROM turns WHERE state IN ({marks})
                    AND vendor_id IS NOT NULL AND next_poll_at IS NOT NULL
                    AND next_poll_at <= ? {not_in}
                    ORDER BY next_poll_at, id LIMIT ?""",  # noqa: S608
                (*states, now, *skip, limit),
            ).fetchall()
        return [_turn(r) for r in rows]

    def billed_turns_since(self, since: float) -> list[BilledTurn]:
        """Turns with usage that finished at or after ``since``, in one query.

        Reads only the columns /savings needs. Safe to call from a worker thread.
        """
        with self._lock:
            rows = self._conn.execute(
                """SELECT j.id AS job_id, j.provider, j.model, j.tier, t.usage, t.finished_at,
                          t.usage_basis, t.vendor_tier
                   FROM turns t JOIN jobs j ON j.id = t.job_id
                   WHERE t.usage IS NOT NULL AND t.finished_at IS NOT NULL
                   AND t.finished_at >= ? ORDER BY t.finished_at""",
                (since,),
            ).fetchall()
        return [
            BilledTurn(
                job_id=r["job_id"],
                provider=r["provider"],
                model=r["model"],
                tier=r["tier"],
                usage=Usage(**json.loads(r["usage"])),
                finished_at=r["finished_at"],
                usage_basis=r["usage_basis"],
                vendor_tier=r["vendor_tier"],
            )
            for r in rows
        ]

    # Savings ledger

    def _ledger_turn(self, turn_id: int) -> bool:
        """Add one billed turn to its day bucket, unless it is in the ledger already.

        Runs inside the caller's transaction. The cost uses the price in force when
        the turn finished and is frozen in the ledger. A job counts once, in the
        bucket of its first counted turn. Returns True when the turn was added.

        Only a turn whose usage is confirmed (pricing.billing_class: CONFIRMED) adds
        to jobs, turns, tokens and money. An unconfirmed turn adds to
        ``unconfirmed_turns`` and its money to the separate unconfirmed columns; a turn
        the vendor does not bill adds to ``unbilled_turns``.
        Class and cost come from ``pricing.charge`` and are stored on the turn with the
        ledger mark (``_mark_ledgered``); the job and turn views show that stored charge.
        Every finished turn is ledgered exactly once, whatever the provider and
        whichever path ended it: a turn without usage adds to ``unbilled_turns`` when
        its ``usage_basis`` says the vendor does not bill it, otherwise to
        ``unconfirmed_turns`` and ``unknown_amount_turns`` without money (counted,
        amount unknown).
        """
        row = self._conn.execute(
            """SELECT t.job_id, t.usage, t.finished_at, t.ledgered, t.ledger_billing,
                      t.usage_basis,
                      t.vendor_tier, j.provider, j.model, j.tier, j.ledger_counted
               FROM turns t JOIN jobs j ON j.id = t.job_id WHERE t.id = ?""",
            (turn_id,),
        ).fetchone()
        if row is None or row["ledgered"] or row["finished_at"] is None:
            return False
        if row["ledger_billing"] is not None:
            # A stored charge without the ledgered flag breaks the invariant the turns
            # CHECK enforces: the turn may be counted already. Never count it again.
            return False
        usage = Usage(**json.loads(row["usage"])) if row["usage"] is not None else None
        provider, model, tier = row["provider"], row["model"], row["tier"]
        charged = charge(
            self._prices,
            provider,
            model,
            tier,
            usage,
            row["usage_basis"],
            row["vendor_tier"],
            row["finished_at"],
        )
        counted, cost = charged.billing, charged.cost
        priced = cost.standard_usd is not None and cost.tier_usd is not None
        key = (utc_day(row["finished_at"]), provider, tier, model)
        where = "day = ? AND provider = ? AND tier = ? AND model = ?"
        self._conn.execute(
            "INSERT OR IGNORE INTO savings_ledger (day, provider, tier, model) VALUES (?, ?, ?, ?)",
            key,
        )
        # charge() never confirms a turn without usage; the test also narrows the type.
        if counted != CONFIRMED or usage is None:
            self._ledger_unconfirmed(counted, cost, key, where)
            self._mark_ledgered(turn_id, charged)
            return True
        bucket = self._conn.execute(
            f"SELECT standard_usd, actual_usd FROM savings_ledger WHERE {where}",  # noqa: S608
            key,
        ).fetchone()
        standard = Decimal(bucket["standard_usd"])
        actual = Decimal(bucket["actual_usd"])
        if cost.standard_usd is not None and cost.tier_usd is not None:
            standard += cost.standard_usd
            actual += cost.tier_usd
        new_job = 0 if row["ledger_counted"] else 1
        self._conn.execute(
            f"""UPDATE savings_ledger SET jobs = jobs + ?, turns = turns + 1,
                unpriced_turns = unpriced_turns + ?, input_tokens = input_tokens + ?,
                cached_input_tokens = cached_input_tokens + ?,
                output_tokens = output_tokens + ?, thinking_tokens = thinking_tokens + ?,
                tool_use_tokens = tool_use_tokens + ?, standard_usd = ?, actual_usd = ?
                WHERE {where}""",  # noqa: S608
            (
                new_job,
                0 if priced else 1,
                usage.input_tokens,
                usage.cached_input_tokens,
                usage.output_tokens,
                usage.thinking_tokens,
                usage.tool_use_tokens,
                # Fixed-point text: exact, and readable without an exponent.
                format(standard, "f"),
                format(actual, "f"),
                *key,
            ),
        )
        self._mark_ledgered(turn_id, charged)
        if new_job:
            self._conn.execute("UPDATE jobs SET ledger_counted = 1 WHERE id = ?", (row["job_id"],))
        return True

    def _ledger_inconsistent(self, job_id: str) -> bool:
        """True when a turn of the job breaks the ledger invariant of the turns CHECK."""
        row = self._conn.execute(
            """SELECT 1 FROM turns WHERE job_id = ?
               AND (ledgered = 1) != (ledger_billing IS NOT NULL) LIMIT 1""",
            (job_id,),
        ).fetchone()
        return row is not None

    def _mark_ledgered(self, turn_id: int, charged: Charge) -> None:
        """Mark the turn ledgered and store the charge the ledger added for it.

        Same statement, same transaction as the ledger row: a ledgered turn always has
        its charge, and the views read it instead of pricing the turn again.
        """
        cost = charged.cost
        self._conn.execute(
            """UPDATE turns SET ledgered = 1, ledger_billing = ?, ledger_standard_usd = ?,
               ledger_tier_usd = ?, ledger_cost_note = ? WHERE id = ?""",
            (
                charged.billing,
                None if cost.standard_usd is None else format(cost.standard_usd, "f"),
                None if cost.tier_usd is None else format(cost.tier_usd, "f"),
                cost.note,
                turn_id,
            ),
        )

    def _ledger_unconfirmed(
        self, counted: str, cost: Cost, key: tuple[str, str, str, str], where: str
    ) -> None:
        """Count an unconfirmed or unbilled turn in its bucket, outside the totals.

        An unconfirmed turn without a known amount (no token counts, or no price) adds
        to ``unknown_amount_turns`` and nothing to the money.
        """
        if counted == UNBILLED:
            self._conn.execute(
                f"UPDATE savings_ledger SET unbilled_turns = unbilled_turns + 1 WHERE {where}",  # noqa: S608
                key,
            )
            return
        bucket = self._conn.execute(
            f"""SELECT unconfirmed_standard_usd, unconfirmed_actual_usd
                FROM savings_ledger WHERE {where}""",  # noqa: S608
            key,
        ).fetchone()
        standard = Decimal(bucket["unconfirmed_standard_usd"])
        actual = Decimal(bucket["unconfirmed_actual_usd"])
        known = False
        if cost.standard_usd is not None and cost.tier_usd is not None:
            known = True
            standard += cost.standard_usd
            actual += cost.tier_usd
        self._conn.execute(
            f"""UPDATE savings_ledger SET unconfirmed_turns = unconfirmed_turns + 1,
                unknown_amount_turns = unknown_amount_turns + ?,
                unconfirmed_standard_usd = ?, unconfirmed_actual_usd = ? WHERE {where}""",  # noqa: S608
            (0 if known else 1, format(standard, "f"), format(actual, "f"), *key),
        )

    def ledger_entries(self, since_day: str | None = None) -> list[LedgerEntry]:
        """Ledger rows of ``since_day`` (YYYY-MM-DD, UTC) and later, or all rows.

        Safe to call from a worker thread.
        """
        with self._lock:
            rows = self._conn.execute(
                """SELECT * FROM savings_ledger WHERE day >= ?
                   ORDER BY day, provider, tier, model""",
                (since_day or "",),
            ).fetchall()
        amounts = (
            "standard_usd",
            "actual_usd",
            "unconfirmed_standard_usd",
            "unconfirmed_actual_usd",
        )
        return [
            LedgerEntry(
                **{k: r[k] for k in r.keys() if k not in amounts},  # noqa: SIM118
                standard_usd=Decimal(r["standard_usd"]),
                actual_usd=Decimal(r["actual_usd"]),
                unconfirmed_standard_usd=Decimal(r["unconfirmed_standard_usd"]),
                unconfirmed_actual_usd=Decimal(r["unconfirmed_actual_usd"]),
            )
            for r in rows
        ]

    # Retention

    def purge_finished(
        self,
        cutoff: float,
        batch: int,
        *,
        keep_going: Callable[[], bool] | None = None,
        skip: Callable[[str], bool] | None = None,
    ) -> int:
        """Delete finished jobs last updated before ``cutoff``, with their turns and deliveries.

        Runs ``purge_batch`` until a batch deletes fewer than ``batch`` jobs, without
        holding the lock between batches. ``keep_going`` is checked before each batch.
        The broker itself runs the batches from the event loop (see retention.py).
        Returns the number of jobs deleted.
        """
        total = 0
        while keep_going is None or keep_going():
            deleted = self.purge_batch(cutoff, batch, skip=skip)
            total += deleted
            if deleted < batch:
                break
        return total

    def purge_batch(
        self, cutoff: float, batch: int, *, skip: Callable[[str], bool] | None = None
    ) -> int:
        """Delete up to ``batch`` purgeable jobs in one transaction; returns the count.

        Only jobs in a final state (completed, failed, cancelled, incomplete) whose turns
        are all done and that have no pending webhook delivery are purged; a job in any
        other state is never touched, however old. A job for which ``skip(job_id)`` is
        true (its per-job lock is held, for example) is left for a later run.
        """
        if batch < 1:
            raise ValueError("batch must be at least 1")
        with self.transaction():
            ids: list[tuple[str]] = []
            # One query per final state, filling the batch state by state: with an
            # equality on state, the jobs_purge (state, updated_at) index yields the rows
            # in updated_at order, so SQLite needs no sort over the whole backlog and
            # stops as soon as the batch is full. With an IN list over the states it
            # sorts every candidate, subqueries included, before the first row.
            for state in PURGE_STATES:
                if len(ids) >= batch:
                    break
                cursor = self._conn.execute(PURGE_SELECT, purge_select_params(state, cutoff))
                # Read lazily, so skipped jobs do not shorten the batch.
                try:
                    for row in cursor:
                        if skip is not None and skip(row["id"]):
                            continue
                        if self._ledger_inconsistent(row["id"]):
                            # Kept with its evidence for reconciliation: its ledger
                            # charge and flag disagree, so purging could count a turn
                            # twice or drop one the ledger never counted.
                            log.error(
                                "job not purged: a turn's ledger flag and stored charge "
                                "disagree; reconcile the database",
                                extra={"job_id": row["id"]},
                            )
                            continue
                        ids.append((row["id"],))
                        if len(ids) >= batch:
                            break
                finally:
                    cursor.close()
            # The ledger invariant says every billed turn is ledgered already; ledger any
            # that is not before its row goes, so /savings can never lose a billed turn.
            for (job_id,) in ids:
                for turn in self._conn.execute(
                    """SELECT id FROM turns WHERE job_id = ? AND ledgered = 0
                       AND finished_at IS NOT NULL ORDER BY finished_at, id""",
                    (job_id,),
                ).fetchall():
                    self._ledger_turn(int(turn["id"]))
            self._conn.executemany("DELETE FROM deliveries WHERE job_id = ?", ids)
            self._conn.executemany("DELETE FROM turns WHERE job_id = ?", ids)
            self._conn.executemany("DELETE FROM jobs WHERE id = ?", ids)
            if ids:
                # Committed with the deletes: until a checkpoint has reset the log, the
                # purged content may still sit in the main file and in older -wal frames.
                # A stop or a busy checkpoint leaves this row, and later sweeps retry.
                self._conn.execute(
                    """INSERT INTO pending_checkpoint (id, jobs) VALUES (1, ?)
                       ON CONFLICT (id) DO UPDATE SET jobs = jobs + excluded.jobs""",
                    (len(ids),),
                )
        return len(ids)

    def checkpoint_pending(self) -> bool:
        """True when a purge committed deletes that no checkpoint has truncated yet."""
        with self._lock:
            row = self._conn.execute("SELECT 1 FROM pending_checkpoint").fetchone()
        return row is not None

    def _wal_checkpoint(self) -> tuple[int, int, int]:
        row = self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return int(row[0]), int(row[1]), int(row[2])

    def checkpoint_truncate(self) -> tuple[int, int, int]:
        """Copy the -wal file into the database and truncate it to zero bytes.

        Returns SQLite's (busy, log frames, checkpointed frames). busy is 1 when another
        connection (a reader holding a snapshot, a backup, the sqlite3 shell) kept the log
        from being copied in full or reset. The checkpoint then gives up at once instead
        of waiting for the busy timeout, because it runs on the event loop, and the pending
        row that ``purge_batch`` wrote stays for the next sweep. On success the row is
        cleared, and the small write that clears it (no purged content) is checkpointed
        too, so the log ends empty. Without WAL (an in-memory database) it returns
        (0, -1, -1).
        """
        with self._lock:
            timeout = int(self._conn.execute("PRAGMA busy_timeout").fetchone()[0])
            self._conn.execute("PRAGMA busy_timeout = 0")
            try:
                result = self._wal_checkpoint()
                if result[0] == 0 and self.checkpoint_pending():
                    self._conn.execute("DELETE FROM pending_checkpoint")
                    again = self._wal_checkpoint()
                    if again[0]:
                        result = again
            finally:
                self._conn.execute(f"PRAGMA busy_timeout = {timeout}")
            return result

    # Inbound webhook ids

    def record_inbound_delivery(
        self, source: str, webhook_id: str, expires_at: float, now: float
    ) -> bool:
        """Remember a verified inbound ``webhook-id`` until ``expires_at``.

        Returns False when the id is already on record (a vendor retry or a replay inside
        the signature window). Expired ids are pruned in the same transaction, so the
        table holds only the ids of the last signature window, and at most
        INBOUND_IDS_MAX of them: past the cap the oldest go first. Joins the caller's
        transaction, so the caller's follow-up write commits with the id or not at all.
        """
        with self.transaction():
            self._conn.execute("DELETE FROM inbound_deliveries WHERE expires_at < ?", (now,))
            cur = self._conn.execute(
                """INSERT OR IGNORE INTO inbound_deliveries (source, webhook_id, expires_at)
                   VALUES (?, ?, ?)""",
                (source, webhook_id, expires_at),
            )
            if cur.rowcount != 1:
                return False
            # Oldest by expiry, then by insert order (rowid). Reads the expiry index only.
            self._conn.execute(
                """DELETE FROM inbound_deliveries WHERE rowid IN (
                       SELECT rowid FROM inbound_deliveries
                       ORDER BY expires_at DESC, rowid DESC LIMIT -1 OFFSET ?)""",
                (INBOUND_IDS_MAX,),
            )
            return True

    # Poll requests (inbound events)

    def request_poll(self, turn_id: int, now: float) -> None:
        """Store a request to fetch this turn now: the next poll is ``now`` at the latest.

        ``poll_requested_at`` keeps the earliest request that no fetch has answered yet.
        ``schedule_poll`` never sets the next poll later than it, and
        ``open_poll_requests`` finds it again after any other write that did, a restart
        included. A fetch that started after the request clears it (``clear_poll_request``).
        A later request never moves the next poll later: it stays at the earliest of the
        next poll already set, the open request and ``now``. Due turns are served oldest
        first, so a second event must not put the turn behind work that came due since.
        """
        with self._lock:
            self._conn.execute(
                """UPDATE turns SET
                       next_poll_at = MIN(COALESCE(next_poll_at, :now),
                                          COALESCE(poll_requested_at, :now), :now),
                       poll_requested_at = COALESCE(poll_requested_at, :now)
                   WHERE id = :id""",
                {"now": now, "id": turn_id},
            )

    def restore_poll_request(self, turn_id: int, now: float) -> bool:
        """Move the next poll back to the open request's time if a later write pushed it
        later; never later than ``now``, in case the clock stepped back. Returns whether
        it moved. The condition is checked again in the UPDATE itself."""
        with self._lock:
            cur = self._conn.execute(
                """UPDATE turns SET next_poll_at = MIN(poll_requested_at, :now)
                   WHERE id = :id AND poll_requested_at IS NOT NULL
                   AND (next_poll_at IS NULL OR next_poll_at > MIN(poll_requested_at, :now))""",
                {"now": now, "id": turn_id},
            )
        return cur.rowcount == 1

    def schedule_poll(self, turn_id: int, when: float, attempts: int) -> None:
        """Set the next poll and the backoff count, never later than an open poll request."""
        with self._lock:
            self._conn.execute(
                """UPDATE turns SET poll_attempts = :attempts,
                       next_poll_at = CASE
                           WHEN poll_requested_at IS NOT NULL AND poll_requested_at < :when
                           THEN poll_requested_at ELSE :when END
                   WHERE id = :id""",
                {"attempts": attempts, "when": when, "id": turn_id},
            )

    def clear_poll_request(self, turn_id: int) -> None:
        """Close the turn's poll request: a fetch that started after it was recorded, or the
        turn cannot be fetched (no provider), so keeping it would only repeat the attempt."""
        with self._lock:
            self._conn.execute(
                """UPDATE turns SET poll_requested_at = NULL
                   WHERE id = ? AND poll_requested_at IS NOT NULL""",
                (turn_id,),
            )

    def retire_poll_request(self, turn_id: int, kept: float | None) -> None:
        """Close the requests a recorded fetch answered, keeping one made while it ran.

        The fetch answered every request that was open when it started. ``kept`` is the
        time of the earliest request that came in while it ran (None when none did): it
        stays open, due from its own time, so a turn reminded during each fetch does not
        keep the time of a request already answered. Joins the caller's transaction, so
        it commits with the recorded outcome.
        """
        with self._lock:
            self._conn.execute(
                "UPDATE turns SET poll_requested_at = ? WHERE id = ?", (kept, turn_id)
            )

    def oversize_stopped_turns(self) -> list[Turn]:
        """Active turns no longer scheduled for oversized fetch answers, oldest first."""
        states = [s.value for s in ACTIVE]
        marks = ",".join("?" for _ in states)
        with self._lock:
            rows = self._conn.execute(
                f"""SELECT * FROM turns INDEXED BY turns_oversize_stopped
                    WHERE oversize_stopped = 1 AND state IN ({marks})
                    ORDER BY id""",  # noqa: S608
                states,
            ).fetchall()
        return [_turn(r) for r in rows]

    def open_poll_requests(self) -> list[tuple[int, str, bool]]:
        """Turns with an open poll request whose next poll is later than the request, or
        that are done: ``(turn id, job id, done)``. The poller runs it on every scan, so it
        reads the partial index only and costs one index probe while no request is open.
        Ordered by the indexed column: ordered by id, the planner scans the whole table
        when the database has no statistics (no ANALYZE), which is the normal case."""
        active = [s.value for s in ACTIVE]
        marks = ",".join("?" for _ in active)
        with self._lock:
            rows = self._conn.execute(
                f"""SELECT id, job_id, state IN ({marks}) AS active FROM turns
                    WHERE poll_requested_at IS NOT NULL
                    AND (state NOT IN ({marks}) OR next_poll_at IS NULL
                         OR next_poll_at > poll_requested_at)
                    ORDER BY poll_requested_at, id""",  # noqa: S608
                (*active, *active),
            ).fetchall()
        return [(int(r["id"]), str(r["job_id"]), not r["active"]) for r in rows]

    # Deliveries

    def insert_delivery(self, delivery: Delivery) -> None:
        with self._lock:
            self._conn.execute(
                """INSERT INTO deliveries VALUES (
                    :id, :job_id, :event_type, :payload, :state, :attempts,
                    :next_attempt_at, :created_at, :last_status, :last_error, :delivered_at)""",
                asdict(delivery),
            )

    def deliveries_for_job(self, job_id: str) -> list[Delivery]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM deliveries WHERE job_id = ? ORDER BY created_at", (job_id,)
            ).fetchall()
        return [_delivery(r) for r in rows]

    def delivery_count(self, job_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM deliveries WHERE job_id = ?", (job_id,)
            ).fetchone()
        return int(row[0])

    def delivery_heads(
        self,
        job_id: str,
        limit: int,
        *,
        after: tuple[float, str] | None = None,
        latest: bool = False,
    ) -> list[DeliveryHead]:
        """Deliveries of a job without payloads, oldest first, keyset-paged.

        ``after`` is the ``(created_at, id)`` of the last delivery of the previous
        page. ``latest`` takes the newest ``limit`` deliveries instead of the oldest.
        """
        where = "job_id = ?"
        params: list[Any] = [job_id]
        if after is not None:
            where += " AND (created_at > ? OR (created_at = ? AND id > ?))"
            params.extend((after[0], after[0], after[1]))
        order = "DESC" if latest else "ASC"
        with self._lock:
            rows = self._conn.execute(
                f"""SELECT {_DELIVERY_HEAD_COLUMNS} FROM deliveries WHERE {where}
                    ORDER BY created_at {order}, id {order} LIMIT ?""",  # noqa: S608
                (*params, limit),
            ).fetchall()
        heads = [DeliveryHead(**{k: r[k] for k in r.keys()}) for r in rows]  # noqa: SIM118
        return heads[::-1] if latest else heads

    def get_delivery(self, delivery_id: str) -> Delivery | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM deliveries WHERE id = ?", (delivery_id,)
            ).fetchone()
        return _delivery(row) if row else None

    def due_deliveries(self, now: float, limit: int) -> list[Delivery]:
        with self._lock:
            rows = self._conn.execute(
                """SELECT * FROM deliveries WHERE state = 'pending' AND next_attempt_at <= ?
                   ORDER BY next_attempt_at LIMIT ?""",
                (now, limit),
            ).fetchall()
        return [_delivery(r) for r in rows]

    def update_delivery(
        self,
        delivery_id: str,
        *,
        state: str,
        attempts: int,
        next_attempt_at: float,
        last_status: int | None,
        last_error: str | None,
        delivered_at: float | None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """UPDATE deliveries SET state = ?, attempts = ?, next_attempt_at = ?,
                   last_status = ?, last_error = ?, delivered_at = ? WHERE id = ?""",
                (
                    state,
                    attempts,
                    next_attempt_at,
                    last_status,
                    last_error,
                    delivered_at,
                    delivery_id,
                ),
            )

    # Poller progress (GET /health). Counts only; these never return ids or content.

    def next_due_at(self, *, exclude: frozenset[int] | set[int] = frozenset()) -> float | None:
        """Earliest ``next_poll_at`` of a pollable turn, ignoring the ``exclude`` ids."""
        states = [s.value for s in ACTIVE]
        marks = ",".join("?" for _ in states)
        skip = sorted(exclude)
        not_in = f"AND id NOT IN ({','.join('?' for _ in skip)})" if skip else ""
        with self._lock:
            row = self._conn.execute(
                f"""SELECT MIN(next_poll_at) FROM turns WHERE state IN ({marks})
                    AND vendor_id IS NOT NULL AND next_poll_at IS NOT NULL
                    {not_in}""",  # noqa: S608
                (*states, *skip),
            ).fetchone()
        return float(row[0]) if row[0] is not None else None

    def count_due_turns(self, now: float) -> int:
        """Pollable turns whose poll time has passed, fetched right now or not."""
        states = [s.value for s in ACTIVE]
        marks = ",".join("?" for _ in states)
        with self._lock:
            row = self._conn.execute(
                f"""SELECT COUNT(*) FROM turns WHERE state IN ({marks})
                    AND vendor_id IS NOT NULL AND next_poll_at IS NOT NULL
                    AND next_poll_at <= ?""",  # noqa: S608
                (*states, now),
            ).fetchone()
        return int(row[0])

    def overdue_turn_stats(
        self, now: float, grace_seconds: float, time_scales: dict[str, float]
    ) -> tuple[int, float | None]:
        """Count pollable turns past their window plus grace, and the earliest overdue time.

        A turn is overdue from ``submitted_at + (target_hours * 3600 + grace) / scale``,
        with the provider's ``time_scale`` (1.0 for a provider that is not configured),
        the same rule as ``Poller._overdue``; a turn with ``target_hours`` 0 (a
        best-effort tier) is never overdue. Reads active turns only, through the
        ``turns_due`` index on state.
        """
        states = [s.value for s in ACTIVE]
        marks = ",".join("?" for _ in states)
        names = sorted(time_scales)
        cases = " ".join("WHEN ? THEN ?" for _ in names)
        scale = f"(CASE j.provider {cases} ELSE 1.0 END)" if names else "1.0"
        pairs = [v for n in names for v in (n, float(time_scales[n]))]
        with self._lock:
            row = self._conn.execute(
                f"""SELECT COUNT(*), MIN(overdue_at) FROM (
                        SELECT t.submitted_at + (t.target_hours * 3600 + ?) / {scale}
                            AS overdue_at
                        FROM turns t JOIN jobs j ON j.id = t.job_id
                        WHERE t.state IN ({marks}) AND t.vendor_id IS NOT NULL
                            AND t.target_hours > 0)
                    WHERE overdue_at < ?""",  # noqa: S608
                (grace_seconds, *pairs, *states, now),
            ).fetchone()
        return int(row[0]), (float(row[1]) if row[1] is not None else None)

    def count_pending_deliveries(self) -> int:
        """Webhook deliveries still waiting to be sent (index ``deliveries_due``)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM deliveries WHERE state = 'pending'"
            ).fetchone()
        return int(row[0])
