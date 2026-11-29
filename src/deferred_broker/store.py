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

from deferred_broker.pricing import (
    CONFIRMED,
    LEGACY,
    UNBILLED,
    USAGE_UNCOUNTED,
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
from deferred_broker.tool_policy import credential_paths, redact_tool_credentials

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
    # Version 5: continuation reservations (the caller's Idempotency-Key, the turn the
    # caller continued after, a digest of the request), verified inbound webhook ids,
    # and a pending WAL checkpoint after a purge. Turns written before this version
    # were each inserted right after the then latest turn, so their predecessor is
    # seq - 1. No statement may contain a semicolon: migrate() splits on it.
    """
    ALTER TABLE turns ADD COLUMN idempotency_key TEXT;
    ALTER TABLE turns ADD COLUMN after_seq INTEGER;
    ALTER TABLE turns ADD COLUMN request_hash TEXT;
    UPDATE turns SET after_seq = seq - 1 WHERE seq > 1;
    CREATE UNIQUE INDEX turns_idempotency_key ON turns (job_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL;
    CREATE TABLE inbound_deliveries (
        source TEXT NOT NULL,
        webhook_id TEXT NOT NULL,
        expires_at REAL NOT NULL,
        PRIMARY KEY (source, webhook_id)
    );
    CREATE INDEX inbound_deliveries_expiry ON inbound_deliveries (expires_at);
    CREATE TABLE pending_checkpoint (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        jobs INTEGER NOT NULL
    );
    """,
    # Version 6: vendor tier and usage provenance per turn, the refusal text, and
    # separate ledger counts for turns whose usage is not confirmed. Only columns are
    # added: ledger rows written before this version keep every value, and turns from
    # before it have a NULL usage_basis, which the ledger counts as 1.2 did (LEGACY in
    # pricing.billing_class). No statement may contain a semicolon: migrate() splits.
    """
    ALTER TABLE turns ADD COLUMN vendor_tier TEXT;
    ALTER TABLE turns ADD COLUMN usage_basis TEXT;
    ALTER TABLE turns ADD COLUMN refusal TEXT;
    ALTER TABLE savings_ledger ADD COLUMN unconfirmed_turns INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE savings_ledger ADD COLUMN unbilled_turns INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE savings_ledger ADD COLUMN unconfirmed_standard_usd TEXT NOT NULL DEFAULT '0';
    ALTER TABLE savings_ledger ADD COLUMN unconfirmed_actual_usd TEXT NOT NULL DEFAULT '0';
    """,
    # Version 7: tool declarations stored before 1.3 may carry credentials (an MCP
    # authorization value, headers, a key in a URL). tools_redacted is NULL for a row
    # not checked yet, 0 for a checked row and 1 for a row whose credentials were
    # removed. SQL cannot apply the redaction rules, so Store.redact_stored_tools()
    # rewrites the NULL rows at startup, restart-idempotent like the version 4 ledger
    # backfill. Rows without tools need no check. No statement may contain a semicolon.
    """
    ALTER TABLE jobs ADD COLUMN tools_redacted INTEGER;
    UPDATE jobs SET tools_redacted = 0 WHERE tools IS NULL
    """,
    # Version 8: an inbound poll request that no fetch has answered yet, kept with its
    # turn. Before, it lived in process memory only: a cancel that ended after the event
    # pushed the poll back, and a restart before the next scan lost the request while the
    # event's webhook-id stayed on record, so the vendor's retry was a duplicate. NULL
    # means no request is open. No statement may contain a semicolon: migrate() splits.
    """
    ALTER TABLE turns ADD COLUMN poll_requested_at REAL;
    CREATE INDEX turns_poll_requested ON turns (poll_requested_at)
        WHERE poll_requested_at IS NOT NULL
    """,
    # Version 9: the webhook registration each job was submitted under, as its URL
    # prefix in BROKER_WEBHOOK_ENDPOINTS, so signing never moves to another
    # registration when the operator removes or adds one. NULL for a job stored before
    # this version: WebhookQueue binds those at startup (Store.bind_webhook_endpoints).
    # Tool declarations checked by an earlier 1.3 build are checked again, now also for
    # credentials in URL paths: 0 becomes NULL (unchecked) and 1 becomes 2 (redacted,
    # check again), so the sweep keeps such a job redacted. The ledger also counts the
    # unconfirmed turns whose amount is unknown (no token counts, or no price), so the
    # unconfirmed money can be read as a sum of known amounts. No statement may contain
    # a semicolon: migrate() splits.
    """
    ALTER TABLE jobs ADD COLUMN webhook_endpoint TEXT;
    UPDATE jobs SET tools_redacted = NULL WHERE tools_redacted = 0 AND tools IS NOT NULL;
    UPDATE jobs SET tools_redacted = 2 WHERE tools_redacted = 1 AND tools IS NOT NULL;
    ALTER TABLE savings_ledger ADD COLUMN unknown_amount_turns INTEGER NOT NULL DEFAULT 0
    """,
]

# Rows the startup sweep of stored tool declarations reads per transaction.
REDACT_BATCH = 200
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
    # True when the version 7 sweep removed credentials from tools stored before 1.3.
    # Such tools are not what the caller declared, so they are never sent again.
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
    # (pricing.USAGE_*; None before 1.3), and a refusal explanation from the model.
    vendor_tier: str | None = None
    usage_basis: str | None = None
    refusal: str | None = None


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
    # Turns kept out of the fields above (from version 6): usage not confirmed by a
    # terminal response at the priced vendor tier, with its money apart, and turns the
    # vendor documents as not billed.
    unconfirmed_turns: int = 0
    unbilled_turns: int = 0
    unconfirmed_standard_usd: Decimal = Decimal(0)
    unconfirmed_actual_usd: Decimal = Decimal(0)
    # Of unconfirmed_turns, those whose amount is unknown (no token counts, or no price;
    # from version 9). The unconfirmed money above sums the known amounts only.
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
        tools_redacted=bool(row["tools_redacted"]),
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
        # Backfills turns billed before the ledger existed (v1.1 databases) and marks
        # turns finished before 1.3 without usage as ledgered, uncounted; idempotent.
        self.ledger_unledgered()
        # Removes credentials from tool declarations stored before 1.3; idempotent.
        self.redact_stored_tools()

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

    def bind_webhook_endpoints(
        self, resolve: Callable[[str], str | None], job_id: str | None = None
    ) -> int:
        """Record the registration of jobs stored before version 9; returns how many.

        ``resolve`` maps a webhook_url to the prefix of the registration that covers it
        now, or None. Only rows with a webhook_url and no recorded registration are
        read, all of them or only ``job_id``. A URL that no registration covers stays
        unbound: its deliveries are not sent, as for any unregistered URL, and it is
        bound once the operator registers it. Restart-idempotent; one transaction.
        """
        bound = 0
        with self.transaction():
            rows = self._conn.execute(
                """SELECT id, webhook_url FROM jobs
                   WHERE webhook_url IS NOT NULL AND webhook_endpoint IS NULL
                   AND (? IS NULL OR id = ?)""",
                (job_id, job_id),
            ).fetchall()
            for row in rows:
                prefix = resolve(row["webhook_url"])
                if prefix is not None:
                    self._conn.execute(
                        "UPDATE jobs SET webhook_endpoint = ? WHERE id = ?", (prefix, row["id"])
                    )
                    bound += 1
        return bound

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
            "vendor_tier",
            "usage_basis",
            "refusal",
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
            if fields.get("finished_at") is not None:
                # A turn this version ends without usage and without the adapter's
                # statement has unknown token counts. A NULL basis on a finished turn
                # then always means a turn finished before 1.3 (see _ledger_turn).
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

        Only a turn whose usage is confirmed (pricing.billing_class: CONFIRMED, or
        LEGACY for turns from before 1.3) adds to jobs, turns, tokens and money. An
        unconfirmed turn adds to ``unconfirmed_turns`` and its money to the separate
        unconfirmed columns; a turn the vendor does not bill adds to ``unbilled_turns``.
        Class and cost come from ``pricing.charge``, which the job and turn views use
        too. Every finished turn is ledgered exactly once, whatever the provider and
        whichever path ended it: a turn without usage adds to ``unbilled_turns`` when
        its ``usage_basis`` says the vendor does not bill it, otherwise to
        ``unconfirmed_turns`` and ``unknown_amount_turns`` without money (counted,
        amount unknown). The exception is a turn finished before 1.3 without usage
        (LEGACY: ``usage_basis`` NULL, which this version never leaves on a finished
        turn): 1.2 left it out of the ledger, so it is marked ledgered without being
        counted, and False is returned for it.
        """
        row = self._conn.execute(
            """SELECT t.job_id, t.usage, t.finished_at, t.ledgered, t.usage_basis,
                      t.vendor_tier, j.provider, j.model, j.tier, j.ledger_counted
               FROM turns t JOIN jobs j ON j.id = t.job_id WHERE t.id = ?""",
            (turn_id,),
        ).fetchone()
        if row is None or row["ledgered"] or row["finished_at"] is None:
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
        if counted == LEGACY and usage is None:
            # As 1.2 counted it: not at all.
            self._conn.execute("UPDATE turns SET ledgered = 1 WHERE id = ?", (turn_id,))
            return False
        priced = cost.standard_usd is not None and cost.tier_usd is not None
        key = (utc_day(row["finished_at"]), provider, tier, model)
        where = "day = ? AND provider = ? AND tier = ? AND model = ?"
        self._conn.execute(
            "INSERT OR IGNORE INTO savings_ledger (day, provider, tier, model) VALUES (?, ?, ?, ?)",
            key,
        )
        # charge() never confirms a turn without usage; the test also narrows the type.
        if counted not in (CONFIRMED, LEGACY) or usage is None:
            self._ledger_unconfirmed(counted, cost, key, where)
            self._conn.execute("UPDATE turns SET ledgered = 1 WHERE id = ?", (turn_id,))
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
        self._conn.execute("UPDATE turns SET ledgered = 1 WHERE id = ?", (turn_id,))
        if new_job:
            self._conn.execute("UPDATE jobs SET ledger_counted = 1 WHERE id = ?", (row["job_id"],))
        return True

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

    def ledger_unledgered(self) -> int:
        """Ledger every finished turn that is not in the ledger yet; returns the count.

        Idempotent. Run at startup, before the startup recovery, it backfills turns
        billed before the ledger existed (v1.1). Turns finished before 1.3 without
        usage are marked ledgered without being counted, as 1.2 left them out. Turns
        the startup recovery ends (``fail_stale_submitting``) are ledgered in that
        recovery's own transaction, and a purge ledgers what it deletes, so neither
        waits for a later start. Turns are taken in ``finished_at`` order, so a job
        counts on its first day.
        """
        with self.transaction():
            rows = self._conn.execute(
                """SELECT id FROM turns WHERE ledgered = 0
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

    def redact_stored_tools(self) -> int:
        """Rewrite tool declarations stored before 1.3 without credentials.

        Reads only rows that migrations 7 and 9 left unchecked (``tools_redacted`` NULL,
        or 2 for a row an earlier 1.3 build already redacted), in batches; each batch
        commits its rewrites, its marks and a pending checkpoint together, so a stop
        part way leaves the rest for the next start. A row whose declarations hold
        credentials by the precise rules (``tool_policy.credential_paths`` with
        ``opaque=False``: credential names, userinfo, credential-named parameters, known
        formats, JWTs, ``Bearer`` values; never the opaque URL heuristic, whose false
        positive would rewrite a declaration for good) gets ``redact_tool_credentials``
        applied and ``tools_redacted`` 1: only the credential fields and URL parts are
        removed, every other declaration and field stays as stored. Any other row is
        left as it is, with 0, or 1 when it was redacted before. The walk and the copy
        are iterative, so any depth 1.2 could store is handled; the submit depth limit
        applies to new submissions only. secure_delete zeroes the old values in the
        pages, and the checkpoint at the end copies those pages over the main file and
        empties the log, as after a purge. Returns the number of rows rewritten.
        """
        changed = 0
        last = ""
        while True:
            with self.transaction():
                rows = self._conn.execute(
                    """SELECT id, tools, tools_redacted FROM jobs
                       WHERE (tools_redacted IS NULL OR tools_redacted = 2) AND id > ?
                       ORDER BY id LIMIT ?""",
                    (last, REDACT_BATCH),
                ).fetchall()
                rewritten = 0
                for row in rows:
                    last = row["id"]
                    try:
                        tools = json.loads(row["tools"]) if row["tools"] else None
                    except RecursionError:
                        # Deeper than this interpreter's JSON parser reaches (about
                        # 10,000 levels). 1.2 parsed the same text at submit, so only
                        # another Python build gets here; unreadable means unchecked,
                        # so the declarations are dropped (fail closed).
                        found, clean = True, None
                    else:
                        # Precise rules only: the opaque URL rule can be wrong, and
                        # this rewrite is permanent and blocks continuation.
                        found = bool(credential_paths(tools, opaque=False))
                        clean = redact_tool_credentials(tools, opaque=False) if found else tools
                    if found:
                        self._conn.execute(
                            "UPDATE jobs SET tools = ?, tools_redacted = 1 WHERE id = ?",
                            (_json_or_none(clean), row["id"]),
                        )
                        rewritten += 1
                    else:
                        # A row redacted before stays redacted: its declarations are
                        # not what the caller sent.
                        self._conn.execute(
                            "UPDATE jobs SET tools_redacted = ? WHERE id = ?",
                            (1 if row["tools_redacted"] == 2 else 0, row["id"]),
                        )
                if rewritten:
                    self._conn.execute(
                        """INSERT INTO pending_checkpoint (id, jobs) VALUES (1, ?)
                           ON CONFLICT (id) DO UPDATE SET jobs = jobs + excluded.jobs""",
                        (rewritten,),
                    )
                changed += rewritten
            if len(rows) < REDACT_BATCH:
                break
        if changed:
            # A busy checkpoint, or a stop before it, leaves the pending row; the
            # retention sweep retries it like one after a purge.
            self.checkpoint_truncate()
        return changed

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
        """Store a request to fetch this turn now: the next poll is ``now``.

        ``poll_requested_at`` keeps the earliest request that no fetch has answered yet.
        ``schedule_poll`` never sets the next poll later than it, and
        ``open_poll_requests`` finds it again after any other write that did, a restart
        included. A fetch that started after the request clears it (``clear_poll_request``).
        """
        with self._lock:
            self._conn.execute(
                """UPDATE turns SET next_poll_at = ?,
                       poll_requested_at = COALESCE(poll_requested_at, ?)
                   WHERE id = ?""",
                (now, now, turn_id),
            )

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
