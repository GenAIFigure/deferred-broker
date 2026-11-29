"""SQLite persistence: schema, versioned migrations and repository functions.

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

from deferred_broker.pricing import PriceTable
from deferred_broker.providers.base import ToolCall, Usage
from deferred_broker.states import (
    ACTIVE,
    FINAL,
    TURN_DONE,
    JobState,
    can_transition,
    transition,
)

MIGRATIONS: list[str] = [
    # Version 1
    """
    CREATE TABLE jobs (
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
        last_error TEXT
    );
    CREATE TABLE turns (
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
        UNIQUE (job_id, seq)
    );
    CREATE INDEX turns_due ON turns (state, next_poll_at);
    CREATE INDEX turns_vendor ON turns (vendor_id);
    CREATE TABLE deliveries (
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
    );
    CREATE INDEX deliveries_due ON deliveries (state, next_attempt_at);
    """,
    # Version 2: per-turn output limit, fetch failure counters, idempotency keys.
    """
    ALTER TABLE turns ADD COLUMN max_output_tokens INTEGER;
    ALTER TABLE turns ADD COLUMN fetch_failures INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE turns ADD COLUMN not_found_streak INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE jobs ADD COLUMN idempotency_key TEXT;
    CREATE UNIQUE INDEX jobs_idempotency_key ON jobs (idempotency_key);
    """,
    # Version 3: tools and vendor options per job (JSON text), indexes for GET /jobs,
    # the deliveries of one job and /savings.
    """
    ALTER TABLE jobs ADD COLUMN tools TEXT;
    ALTER TABLE jobs ADD COLUMN vendor_options TEXT;
    CREATE INDEX jobs_created ON jobs (created_at, id);
    CREATE INDEX jobs_state_created ON jobs (state, created_at);
    CREATE INDEX deliveries_job ON deliveries (job_id);
    CREATE INDEX turns_finished ON turns (finished_at);
    """,
    # Version 4: savings ledger, so /savings survives the retention purge. One row per
    # UTC day, provider, tier and model; money as exact Decimal strings.
    """
    CREATE TABLE savings_ledger (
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
        PRIMARY KEY (day, provider, tier, model)
    );
    ALTER TABLE turns ADD COLUMN ledgered INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE jobs ADD COLUMN ledger_counted INTEGER NOT NULL DEFAULT 0;
    CREATE INDEX jobs_purge ON jobs (state, updated_at);
    CREATE INDEX turns_unledgered ON turns (finished_at) WHERE ledgered = 0;
    """,
]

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
class JobSummary:
    """A job with the turn figures that GET /jobs shows, read in one query."""

    job: Job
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


def deadline_missed_by(job: Job, last_finished_at: float | None, now: float) -> bool:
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
    )


def _delivery(row: sqlite3.Row) -> Delivery:
    return Delivery(**{k: row[k] for k in row.keys()})  # noqa: SIM118


class Store:
    """Thin repository over one SQLite connection, safe to share in one process."""

    def __init__(self, path: str, prices: PriceTable | None = None) -> None:
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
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
        if path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
        self.migrate()
        # Backfills turns billed before the ledger existed (v1.1 databases); idempotent.
        self.ledger_unledgered()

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
        with self._lock:
            self._conn.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER)")
            row = self._conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
            return int(row[0] or 0)

    def migrate(self) -> None:
        with self._lock:
            current = self.schema_version()
            for version, script in enumerate(MIGRATIONS, start=1):
                if version <= current:
                    continue
                self._conn.execute("BEGIN")
                try:
                    for statement in script.split(";"):
                        if statement.strip():
                            self._conn.execute(statement)
                    self._conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
                    self._conn.execute("COMMIT")
                except Exception:
                    self._conn.execute("ROLLBACK")
                    raise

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
                    continuation_id, last_error, idempotency_key, tools, vendor_options)
                VALUES (
                    :id, :provider, :model, :tier, :state, :created_at, :updated_at,
                    :deadline, :worst_case_finish, :turns_expected, :max_output_tokens,
                    :instructions, :webhook_url, :metadata, :decision_reason, :estimate,
                    :continuation_id, :last_error, :idempotency_key, :tools, :vendor_options)""",
                {
                    **asdict(job),
                    "state": job.state.value,
                    "metadata": json.dumps(job.metadata),
                    "estimate": json.dumps(job.estimate),
                    "tools": _json_or_none(job.tools),
                    "vendor_options": _json_or_none(job.vendor_options),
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
                f"""SELECT j.*,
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
                job=_job(r),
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
        self, now: float, error: str, followup_error: str, *, older_than: float | None = None
    ) -> int:
        """Mark jobs and turns left in ``submitting`` as failed.

        Every such row counts unless ``older_than`` is given; the broker calls this
        at startup only, when no submit of this process can be in flight.
        A first turn in ``submitting`` fails its job. A follow-up turn in ``submitting``
        (from ``/continue``) fails only that turn: the job keeps its state, so the
        caller can decide whether to continue again, and ``last_error`` says why.
        Returns the number of jobs touched.
        """
        submitting, failed = JobState.SUBMITTING.value, JobState.FAILED.value
        # No age limit means every row: compare with +inf.
        before = float("inf") if older_than is None else older_than
        with self.transaction():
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
            self._conn.execute(
                """UPDATE turns SET state = ?, error = ?, finished_at = ?, updated_at = ?
                   WHERE state = ? AND submitted_at < ?""",
                (failed, error, now, now, submitting, before),
            )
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
    ) -> Turn:
        with self._lock:
            cur = self._conn.execute(
                """INSERT INTO turns (job_id, seq, state, target_hours, submitted_at,
                   updated_at, max_output_tokens) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (job_id, seq, state.value, target_hours, now, now, max_output_tokens),
            )
            turn = self.get_turn(int(cur.lastrowid or 0))
            assert turn is not None
            return turn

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
        turns = self.turns_for_job(job_id)
        return turns[-1] if turns else None

    def latest_vendor_turn(self, job_id: str) -> Turn | None:
        """The newest turn the vendor accepted; skips follow-ups that never got a vendor id."""
        with self._lock:
            row = self._conn.execute(
                """SELECT * FROM turns WHERE job_id = ? AND vendor_id IS NOT NULL
                   ORDER BY seq DESC LIMIT 1""",
                (job_id,),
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
                elif key == "overdue":
                    value = int(bool(value))
                values[key] = value
            assignments = ", ".join(f"{k} = :{k}" for k in values)
            self._conn.execute(
                f"UPDATE turns SET {assignments} WHERE id = :turn_id",  # noqa: S608
                {**values, "turn_id": turn_id},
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
                """SELECT j.id AS job_id, j.provider, j.model, j.tier, t.usage, t.finished_at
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
            )
            for r in rows
        ]

    # Savings ledger

    def _ledger_turn(self, turn_id: int) -> bool:
        """Add one billed turn to its day bucket, unless it is in the ledger already.

        Runs inside the caller's transaction. The cost uses the price in force when
        the turn finished and is frozen in the ledger. A job counts once, in the
        bucket of its first ledgered turn. Returns True when the turn was added.
        """
        row = self._conn.execute(
            """SELECT t.job_id, t.usage, t.finished_at, t.ledgered, j.provider, j.model,
                      j.tier, j.ledger_counted
               FROM turns t JOIN jobs j ON j.id = t.job_id WHERE t.id = ?""",
            (turn_id,),
        ).fetchone()
        if row is None or row["ledgered"] or row["usage"] is None or row["finished_at"] is None:
            return False
        usage = Usage(**json.loads(row["usage"]))
        provider, model, tier = row["provider"], row["model"], row["tier"]
        cost = self._prices.cost(provider, model, tier, usage, row["finished_at"])
        priced = cost.standard_usd is not None and cost.tier_usd is not None
        key = (utc_day(row["finished_at"]), provider, tier, model)
        where = "day = ? AND provider = ? AND tier = ? AND model = ?"
        self._conn.execute(
            "INSERT OR IGNORE INTO savings_ledger (day, provider, tier, model) VALUES (?, ?, ?, ?)",
            key,
        )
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
        self._conn.execute("UPDATE turns SET ledgered = 1 WHERE id = ?", (turn_id,))
        if new_job:
            self._conn.execute("UPDATE jobs SET ledger_counted = 1 WHERE id = ?", (row["job_id"],))
        return True

    def ledger_unledgered(self) -> int:
        """Ledger every billed turn that is not in the ledger yet; returns the count.

        Idempotent. Run at startup, it backfills turns from before the ledger (v1.1).
        Turns are taken in ``finished_at`` order, so a job counts on its first day.
        """
        with self.transaction():
            rows = self._conn.execute(
                """SELECT id FROM turns WHERE ledgered = 0 AND usage IS NOT NULL
                   AND finished_at IS NOT NULL ORDER BY finished_at, id"""
            ).fetchall()
            return sum(1 for r in rows if self._ledger_turn(int(r["id"])))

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
        return [
            LedgerEntry(
                **{k: r[k] for k in r.keys() if k not in ("standard_usd", "actual_usd")},  # noqa: SIM118
                standard_usd=Decimal(r["standard_usd"]),
                actual_usd=Decimal(r["actual_usd"]),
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
                       AND usage IS NOT NULL AND finished_at IS NOT NULL
                       ORDER BY finished_at, id""",
                    (job_id,),
                ).fetchall():
                    self._ledger_turn(int(turn["id"]))
            self._conn.executemany("DELETE FROM deliveries WHERE job_id = ?", ids)
            self._conn.executemany("DELETE FROM turns WHERE job_id = ?", ids)
            self._conn.executemany("DELETE FROM jobs WHERE id = ?", ids)
        return len(ids)

    def checkpoint_truncate(self) -> tuple[int, int, int]:
        """Copy the -wal file into the database and truncate it to zero bytes.

        Returns SQLite's (busy, log frames, checkpointed frames). busy is 1 when a reader
        kept the log from being reset; the broker has one connection, so it is 0 in
        practice. Without WAL (an in-memory database) it returns (0, -1, -1).
        """
        with self._lock:
            row = self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            return int(row[0]), int(row[1]), int(row[2])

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
        the same rule as ``Poller._overdue``. Reads active turns only, through the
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
                        WHERE t.state IN ({marks}) AND t.vendor_id IS NOT NULL)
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
