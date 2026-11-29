"""Polls vendor turns that are still running, with per-turn backoff.

All state lives in SQLite, so a restarted broker resumes where it stopped.
Mutations of one job (continue, cancel, applying a fetched status, an
inbound poke) are serialised by a per-job asyncio lock. The lock is
process-local, which is one reason the broker runs as a single process.
Each recorded outcome (turn, job state, webhook, next poll) is written in
one SQLite transaction, so a stop leaves either all of it or none.

Scheduling is per turn: the dispatcher in ``Poller.run`` starts one task per
due turn, oldest due first, up to ``poll_concurrency`` at a time, and never
waits for running fetches before it starts the next due turn. Each fetch has
its own time limit (``poll_fetch_timeout_seconds``), so one slow vendor call
delays only its own job.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import random
import re
import sqlite3
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass

from deferred_broker.config import Settings
from deferred_broker.logging import get_logger, sanitise
from deferred_broker.pricing import USAGE_FINAL, USAGE_INTERIM, USAGE_UNCOUNTED
from deferred_broker.providers.base import Provider, ProviderError, TurnStatus
from deferred_broker.providers.http import LIMIT_NAME
from deferred_broker.states import TURN_DONE, JobState, can_transition
from deferred_broker.store import Job, Store, Turn
from deferred_broker.webhooks import WebhookQueue, capped_growth

log = get_logger(__name__)

# The dispatcher counts as stalled when it has not completed a scan for
# max(STALL_MIN_SECONDS, STALL_SCANS * poll_scan_seconds); GET /health then answers 503.
STALL_MIN_SECONDS = 60.0
STALL_SCANS = 10
# GET /health needs no token, so its counts come from a snapshot at most this old:
# however often it is called, the count queries run at most once per interval.
PROGRESS_TTL_SECONDS = 5.0
PROVIDER_MISSING = (
    "provider {name!r} is not configured on this broker, so this job is not polled; "
    "configure it again and restart to resume"
)
SUBMIT_UNKNOWN = "submit outcome unknown; check the vendor console"
# Facts only, like every stored error: the continue answer gives the one current
# instruction (a 409 that names accept_unknown_outcome).
FOLLOWUP_UNKNOWN = (
    "a follow-up turn was being created when the broker stopped; the vendor may have "
    "started and billed it, but the broker does not track it; check the vendor console"
)
# A fetch answer over BROKER_VENDOR_MAX_RESPONSE_BYTES is the same on every fetch until
# the operator raises the limit. After this many in a row (no other fetch outcome between
# them) the turn is no longer scheduled; it keeps its state and vendor id, and the turn
# and the job say so. A restart with a higher limit polls it again (see
# Poller.resume_oversize_stops). Five fetches at the backoff rate is long enough to rule
# out one odd answer and short enough not to keep fetching the same large answer.
OVERSIZE_STOP_AFTER = 5
# The run and the stop are the turn's own columns (oversize_count, oversize_limit,
# oversize_stopped). The note below only shows them in the turn's and the job's error;
# nothing reads a count or a stop back from it, so a write of another error, by a cancel
# for example, cannot end a stop.
_OVERSIZE_NOTE = re.compile(rf"{LIMIT_NAME}=[0-9]+: (?:oversized fetch|polling stopped after) ")


# The start of the job note after a fetch that was never sent; the next recorded answer
# replaces it, a status that was read clears it (_record_status).
_UNSENT_SHOWN = "fetch not sent to the vendor, not counted, still polling"


def shows_oversize(error: str | None) -> bool:
    """True when ``error`` is the note that shows an oversize run or stop."""
    return _OVERSIZE_NOTE.match(error or "") is not None


# How a vendor answer about a turn counts (answer_kind).
READ = "read"  # a 2xx whose status the adapter read
OVERSIZED = "oversized"  # a 2xx over BROKER_VENDOR_MAX_RESPONSE_BYTES
NOT_FOUND = "not_found"  # HTTP 404
# A call that failed before its request was written (ProviderError.not_sent): the vendor
# never saw it, so it says nothing about the turn.
NOT_SENT = "not_sent"
# Anything else: another HTTP error, a 2xx whose body could not be parsed, a timeout,
# a transport error or an adapter error.
FAILED = "failed"


def answer_kind(status: TurnStatus | None, error: BaseException | None) -> str:
    """How a vendor answer about a turn counts, from its HTTP outcome alone.

    ``status_code`` and ``oversized`` are set by the HTTP layer from the response itself
    (providers/http.py ``vendor_error`` for an HTTP error, ``_too_large`` for a 2xx over
    the limit), before and apart from any parsing of the body. So a body that cannot be
    parsed is never counted as a 404, and only a status the adapter read counts as read.
    """
    if status is not None:
        return READ
    if isinstance(error, ProviderError):
        if error.oversized:
            return OVERSIZED
        if error.not_sent and error.status_code is None:
            return NOT_SENT
        if error.status_code == 404:
            return NOT_FOUND
    return FAILED


@dataclass(frozen=True)
class AnswerCounts:
    """The runs kept per turn: failed fetches, 404 answers, oversized answers."""

    fetch_failures: int
    not_found_streak: int
    oversized: int


def count_answer(before: AnswerCounts, kind: str) -> AnswerCounts:
    """The rule for every fetch answer about a turn.

    It applies alike to a fetch result that is recorded and to one dropped because
    another request holds the job's lock. Each run counts its own kind of answer in a
    row, and any other answer ends it: a 404 adds to the 404 run and an oversized answer
    to the oversize run, anything else resets them. Failed fetches count 404s, unparsed
    answers and errors; a 2xx ends that run, the oversized one included: the vendor
    answered for the turn, and its own run stops polling (OVERSIZE_STOP_AFTER) instead of
    failing a turn the vendor still holds. Whether to fail or stop the turn is decided
    only on a recorded fetch result, under the job's lock. A fetch that was never sent
    counts nowhere: every run stays as it was. A cancel answer counts by ``count_cancel``.
    """
    if kind == NOT_SENT:
        return before
    failures = 0 if kind in (READ, OVERSIZED) else before.fetch_failures + 1
    return AnswerCounts(
        fetch_failures=failures,
        not_found_streak=before.not_found_streak + 1 if kind == NOT_FOUND else 0,
        oversized=before.oversized + 1 if kind == OVERSIZED else 0,
    )


def count_cancel(before: AnswerCounts, kind: str) -> AnswerCounts:
    """The rule for the answer to a cancel: only what it shows about the turn's existence.

    A cancel is not a fetch, so it adds to no failure or oversize run and ends none. A
    404 for the vendor id adds to the 404 run; a 2xx (read or over the size limit) shows
    the vendor still holds the turn and ends it. A cancel that failed (a 5xx, a timeout, a
    broken connection, an answer that could not be parsed, a cancel never sent) said
    nothing about the turn and changes nothing.
    """
    if kind == NOT_FOUND:
        streak = before.not_found_streak + 1
    elif kind in (READ, OVERSIZED):
        streak = 0
    else:
        streak = before.not_found_streak
    return AnswerCounts(before.fetch_failures, streak, before.oversized)


def _counts_before(turn: Turn, limit: int | None) -> AnswerCounts:
    """The runs stored with ``turn``; the oversize run counts at ``limit`` only."""
    oversized = turn.oversize_count if turn.oversize_limit == limit else 0
    return AnswerCounts(turn.fetch_failures, turn.not_found_streak, oversized)


# The oversize columns once a run has ended: no count, no limit, no stop.
_NO_OVERSIZE_RUN: dict[str, object] = {
    "oversize_count": 0,
    "oversize_limit": None,
    "oversize_stopped": False,
}


def _oversize_text(limit: int, count: int, vendor_id: str | None, text: str) -> str | None:
    return sanitise(
        f"{LIMIT_NAME}={limit}: oversized fetch {count} of {OVERSIZE_STOP_AFTER} "
        f"for vendor id {vendor_id}, still polling; {text}"
    )


def stall_threshold(settings: Settings) -> float:
    """Seconds without a completed dispatcher scan after which /health reports degraded."""
    return max(STALL_MIN_SECONDS, STALL_SCANS * settings.poll_scan_seconds)


@dataclass(frozen=True)
class _Counts:
    taken_at: float
    due: int
    overdue: int
    oldest_overdue_at: float | None
    webhook_queue: int


@dataclass(frozen=True)
class Progress:
    """Poller figures for GET /health: counts and ages only, never ids or content.

    The count fields are ``None`` when they were not read (database unreachable).
    """

    last_scan_age_seconds: float | None
    in_flight: int
    due: int | None
    overdue: int | None
    oldest_overdue_seconds: float | None
    webhook_queue: int | None
    stalled: bool


class JobLocks:
    """One asyncio lock per job id, dropped when nobody holds or waits for it."""

    def __init__(self) -> None:
        self._locks: dict[str, asyncio.Lock] = {}
        self._users: dict[str, int] = {}

    @contextlib.asynccontextmanager
    async def hold(self, job_id: str) -> AsyncIterator[None]:
        lock = self._locks.setdefault(job_id, asyncio.Lock())
        self._users[job_id] = self._users.get(job_id, 0) + 1
        try:
            async with lock:
                yield
        finally:
            self._users[job_id] -= 1
            if not self._users[job_id]:
                del self._users[job_id]
                del self._locks[job_id]

    def is_held(self, job_id: str) -> bool:
        """True while a coroutine holds the lock.

        Between a release and the moment a waiting coroutine runs, this is False even
        though that waiter is about to take the lock; use ``is_busy`` to cover it.
        """
        lock = self._locks.get(job_id)
        return lock is not None and lock.locked()

    def is_busy(self, job_id: str) -> bool:
        """True while any coroutine holds or waits for the lock of this job."""
        return self._users.get(job_id, 0) > 0


class Poller:
    def __init__(
        self,
        store: Store,
        providers: dict[str, Provider],
        settings: Settings,
        webhooks: WebhookQueue,
        *,
        clock: Callable[[], float] = time.time,
        rand: Callable[[], float] = random.random,
    ) -> None:
        self._store = store
        self._providers = providers
        self._settings = settings
        self._webhooks = webhooks
        self._clock = clock
        self._rand = rand
        self._wake = asyncio.Event()
        self.locks = JobLocks()
        self._in_flight: set[int] = set()  # turns with a fetch in progress
        self._repoll: set[int] = set()  # turns poked while their fetch was in flight
        # The time of the earliest such poke per turn: the fetch does not answer it, so it
        # stays open, due from that time, when the fetch is recorded.
        self._repoll_at: dict[int, float] = {}
        # One poll task per turn, started by the dispatcher or run_once. A turn id in
        # here is never started again until its task has finished.
        self._tasks: dict[int, asyncio.Task[None]] = {}
        self._started_at = clock()
        self._last_scan_at: float | None = None
        self._counts: _Counts | None = None
        # When the count queries last failed: a failure is cached like a snapshot, so
        # unauthenticated /health calls cannot make a failing database run them often.
        self._counts_failed_at: float | None = None

    def delay(self, attempts: int, target_hours: float, time_scale: float) -> float:
        """Seconds until the next poll.

        The first delay grows with the window (``poll_window_fraction`` of it),
        so an 8h turn is not polled every few seconds. Later delays grow by
        ``poll_factor`` up to the cap. Jitter keeps 50 to 100 percent of it.
        """
        s = self._settings
        base = max(s.poll_start_seconds, target_hours * 3600 * s.poll_window_fraction)
        cap = max(s.poll_cap_seconds, base)
        raw = capped_growth(base, s.poll_factor, attempts, cap)
        return raw * (0.5 + 0.5 * self._rand()) / time_scale

    def schedule(self, turn: Turn, provider: Provider, attempts: int = 0) -> None:
        """Set the next poll by the backoff, never later than an open inbound poll request.

        A cancel that the vendor accepted reschedules its turn when it ends; an event that
        came in meanwhile asked for a fetch now, and must not be pushed back by that.
        """
        when = self._clock() + self.delay(attempts, turn.target_hours, provider.time_scale)
        self._store.schedule_poll(turn.id, when, attempts)

    def request_poll(self, turn: Turn) -> bool:
        """Ask for a fetch of this turn now (inbound webhook); never waits for the job's lock.

        Payload content is never trusted: the fetch reads the state from the vendor. The
        request is stored with the turn (``Store.request_poll``): the next poll is now at
        the latest (an earlier due time is kept), and the request stays open until a fetch
        that started after it is recorded. A lock holder's reschedule cannot push it back
        (``schedule``), any other later write is undone once the lock is free
        (``restore_poll_requests``, back to the request time), and a restart keeps it.
        Requests coalesce: several before the fetch make one fetch. It does not wait for
        the job's lock, which a cancel or a follow-up create may hold for up to its own
        time limit, so an inbound delivery is acknowledged at once. Returns False when the
        turn is finished or gone.
        """
        current = self._store.get_turn(turn.id)
        if current is None or current.state in TURN_DONE:
            return False
        now = self._clock()
        if current.id in self._in_flight:
            # The fetch in flight may have left the vendor before this event: it does not
            # answer the request, and the turn is fetched again once it is recorded, due
            # from the time of the earliest such event (poll_turn).
            self._repoll.add(current.id)
            self._repoll_at[current.id] = min(self._repoll_at.get(current.id, now), now)
        self._store.request_poll(current.id, now)
        self._wake.set()
        return True

    async def poke(self, turn: Turn) -> None:
        """``request_poll`` for callers that await it; returns at once."""
        self.request_poll(turn)

    def restore_poll_requests(self) -> int:
        """Bring back open poll requests that a later write pushed back; returns how many.

        Runs at startup and at the start of every scan. A turn whose job lock is held or
        waited for is left until the lock is free, because its holder may still write the
        turn; a turn with a fetch in flight is left to that fetch. A done turn's request
        is closed, there is nothing left to fetch.

        The next poll goes back to the time of the request, not the time of the scan:
        due turns are served oldest first, and a move to now on every scan put the turn
        behind all work that came due since, so under steady load it was never fetched.
        """
        now = self._clock()
        restored = 0
        for turn_id, job_id, done in self._store.open_poll_requests():
            if done:
                self._store.clear_poll_request(turn_id)
            elif (
                not self.locks.is_busy(job_id)
                and turn_id not in self._in_flight
                and self._store.restore_poll_request(turn_id, now)
            ):
                restored += 1
        return restored

    def fail_stale_submits(self) -> int:
        """Fail every job and turn still in ``submitting``. Call at startup only.

        One process owns the database, so at startup a row in ``submitting``
        lost its vendor create to a stop, whatever its age. While running, a
        submit in flight is in ``submitting`` too, so this never runs per scan.
        A job failed here gets its ``job.failed`` webhook in the same transaction.
        """
        now = self._clock()

        def failed(job: Job) -> None:
            self._webhooks.enqueue(job, JobState.FAILED, None)

        count = self._store.fail_stale_submitting(
            now, SUBMIT_UNKNOWN, FOLLOWUP_UNKNOWN, on_job_failed=failed
        )
        if count:
            log.warning("jobs left in submitting marked failed", extra={"jobs": count})
        return count

    def reconcile(self) -> int:
        """Mirror finished turns on jobs left active, and queue their webhooks.

        Call at startup, after ``fail_stale_submits``. Returns the number of jobs fixed.
        A defensive check: every writer of this release moves a turn to a finished state
        and its job in one transaction, so a stop cannot leave a job active with its
        newest vendor turn finished. Only a write outside the broker (a second process,
        a hand edit, an inconsistent restore) can; the warning below counts such jobs.
        """
        now = self._clock()
        with self._store.transaction():
            fixed = self._store.mirror_finished_turns(now)
            for job, turn in fixed:
                self._webhooks.enqueue(job, job.state, turn.output_text)
        if fixed:
            log.warning(
                "jobs whose turn had finished were still active; state mirrored",
                extra={"jobs": len(fixed)},
            )
        return len(fixed)

    def resume_oversize_stops(self) -> int:
        """Schedule again the turns stopped for an oversized answer, if the limit is higher.

        Call at startup. A stopped turn is found by its own stop (``oversize_stopped``),
        whatever its error text says now; it is polled at once when
        BROKER_VENDOR_MAX_RESPONSE_BYTES is now above the limit it was stopped with, and
        stays stopped (with a warning) otherwise. A stopped turn that has a next poll (an
        inbound event asked for one) is left to that fetch. Returns the number of turns
        scheduled again.
        """
        limit = self._settings.vendor_max_response_bytes
        now = self._clock()
        resumed: list[str] = []
        still: list[str] = []
        for turn in self._store.oversize_stopped_turns():
            if turn.next_poll_at is not None:
                continue
            if turn.oversize_limit is not None and limit <= turn.oversize_limit:
                still.append(turn.job_id)
                continue
            with self._store.transaction():
                shown = {"error": None} if shows_oversize(turn.error) else {}
                self._store.update_turn(
                    turn.id, next_poll_at=now, updated_at=now, **_NO_OVERSIZE_RUN, **shown
                )
                job = self._store.get_job(turn.job_id)
                if job is not None and shows_oversize(job.last_error):
                    self._store.set_job_error(job.id, None, now)
            resumed.append(turn.job_id)
        if resumed:
            log.info(
                "turns stopped for an oversized answer are polled again",
                extra={"jobs": len(resumed), "limit": limit},
            )
        if still:
            log.warning(
                f"turns are not polled: their fetch answer was over {LIMIT_NAME}; raise it "
                "and restart to read them",
                extra={"jobs": len(still), "limit": limit, "job_ids": still[:20]},
            )
        return len(resumed)

    def _overdue(self, turn: Turn, provider: Provider | None, running: bool, now: float) -> bool:
        if turn.target_hours <= 0:
            # A best-effort tier (no vendor completion target, stored as 0 h): nothing to
            # be overdue against. Only the caller's own deadline counts (deadline_missed).
            return False
        scale = provider.time_scale if provider is not None else 1.0
        overdue_at = (
            turn.submitted_at
            + (turn.target_hours * 3600 + self._settings.overdue_grace_seconds) / scale
        )
        return turn.overdue or (running and now > overdue_at)

    def apply(self, turn: Turn, status: TurnStatus) -> None:
        """Record a vendor status on a turn and mirror it on the job.

        Callers hold the job's lock.
        """
        # Re-read: the turn may have changed while the vendor call was in flight.
        turn = self._store.get_turn(turn.id) or turn
        now = self._clock()
        provider = self._providers.get(self._job_provider(turn))
        overdue = self._overdue(turn, provider, status.state not in TURN_DONE, now)

        if status.state != turn.state and not can_transition(turn.state, status.state):
            # Expected while cancelling (the vendor still reports in_progress); odd otherwise.
            level = logging.DEBUG if turn.state is JobState.CANCELLING else logging.WARNING
            log.log(
                level,
                "ignoring vendor status that would be an illegal move",
                extra={"turn_id": turn.id, "from": turn.state.value, "to": status.state.value},
            )
            self._store.update_turn(turn.id, overdue=overdue, updated_at=now)
            return

        done = status.state in TURN_DONE
        # Usage provenance: only a terminal vendor response confirms the billed usage,
        # unless the adapter knows better (Google failures, OpenAI failed or cancelled
        # responses, incomplete token counts). Recorded with the usage, so a later local
        # failure of the turn leaves interim usage marked as interim. A terminal status
        # without usage keeps the adapter's statement (an unbilled Google failure has no
        # usage object) or is marked uncounted, so the ledger counts every outcome once.
        basis: str | None = None
        if status.usage is not None:
            basis = (status.usage_basis or USAGE_FINAL) if done else USAGE_INTERIM
        elif done:
            basis = status.usage_basis or USAGE_UNCOUNTED
        # Turn, job state, webhook and reschedule commit together or not at all.
        with self._store.transaction():
            self._store.update_turn(
                turn.id,
                state=status.state,
                vendor_status=status.vendor_status,
                vendor_tier=status.vendor_tier,
                output_text=status.output_text,
                refusal=status.refusal,
                tool_calls=list(status.tool_calls),
                usage=status.usage,
                usage_basis=basis,
                error=status.error,
                continuation_token=status.continuation_token,
                finished_at=now if done else None,
                next_poll_at=None if done else turn.next_poll_at,
                overdue=overdue,
                updated_at=now,
            )
            if status.state != turn.state:
                job = self._store.set_job_state(turn.job_id, status.state, now, status.error)
                if done:
                    self._webhooks.enqueue(job, status.state, status.output_text)
                # Progress resets the backoff.
                if not done and provider is not None:
                    fresh = self._store.get_turn(turn.id)
                    if fresh is not None:
                        self.schedule(fresh, provider, attempts=0)

    def _job_provider(self, turn: Turn) -> str:
        job = self._store.get_job(turn.job_id)
        return job.provider if job is not None else ""

    async def poll_turn(self, turn: Turn) -> None:
        name = self._job_provider(turn)
        provider = self._providers.get(name)
        if provider is None or turn.vendor_id is None:
            # Provider disabled since submit: say so on the job and check again later, slowly.
            async with self.locks.hold(turn.job_id):
                now = self._clock()
                with self._store.transaction():
                    self._store.update_turn(
                        turn.id, next_poll_at=now + self._settings.poll_cap_seconds
                    )
                    # Nothing can fetch it now: an open request would bring the poll back
                    # on every scan (restore_poll_requests).
                    self._store.clear_poll_request(turn.id)
                    if provider is None:
                        message = sanitise(PROVIDER_MISSING.format(name=name))
                        self._store.set_job_error(turn.job_id, message, now)
            return
        self._in_flight.add(turn.id)
        try:
            status: TurnStatus | None = None
            error: Exception | None = None
            seconds = self._settings.poll_fetch_timeout_seconds
            limit = asyncio.timeout(seconds)
            try:
                async with limit:
                    status = await provider.fetch(turn.vendor_id)
            except TimeoutError as exc:
                error = exc
                if limit.expired():
                    # Counted like any failed fetch, so the turn backs off and a vendor
                    # id that always hangs cannot keep a slot busy on every scan.
                    error = ProviderError(f"fetch did not finish within {seconds:g} s")
            except Exception as exc:
                error = exc
            if self.locks.is_held(turn.job_id):
                # A cancel or continue holds the job (up to its own time limit). Do not
                # make the whole scan wait for it: drop this result and poll again soon.
                # The answer still counts by the fetch rule (count_dropped); only the
                # turn's outcome is not recorded. A poke that came in during the fetch still
                # asks for a poll now; this fetch answered nothing, so its request stays.
                poked = turn.id in self._repoll
                self._forget_poke(turn.id)
                soon = 0.0 if poked else self._settings.poll_start_seconds
                with self._store.transaction():
                    self.count_dropped(turn.id, status, error)
                    self._store.update_turn(turn.id, next_poll_at=self._clock() + soon)
                if poked:
                    self._wake.set()
                return
            async with self.locks.hold(turn.job_id):
                self._in_flight.discard(turn.id)
                # The earliest event that came in while this fetch ran or waited for the
                # lock: the result may predate it, so it stays open.
                kept = (
                    self._repoll_at.get(turn.id, self._clock()) if turn.id in self._repoll else None
                )
                self._forget_poke(turn.id)
                fresh = self._store.get_turn(turn.id)
                # Re-check under the lock: a cancel may have ended the turn meanwhile.
                if fresh is None or fresh.state in TURN_DONE:
                    return
                with self._store.transaction():
                    # This fetch started after every request that was open when it
                    # started, so it answers them; a request made while it ran stays open
                    # at its own time. Retired first and with the outcome, so the
                    # reschedule below keeps the next poll no later than the kept request.
                    self._store.retire_poll_request(turn.id, kept)
                    if status is not None:
                        self._record_status(fresh, provider, status)
                    elif error is not None:
                        self._record_error(fresh, provider, error)
                    if kept is not None:
                        again = self._store.get_turn(turn.id)
                        if again is None or again.state in TURN_DONE:
                            self._store.clear_poll_request(turn.id)
                        else:
                            # Due at the kept request's time at the latest, also when the
                            # outcome above left no next poll (an oversize stop).
                            self._store.request_poll(turn.id, kept)
                if kept is not None:
                    self._wake.set()
        finally:
            self._in_flight.discard(turn.id)
            # A task cancelled before it recorded anything leaves the stored request open;
            # the memory of the event goes with it.
            self._forget_poke(turn.id)

    def _forget_poke(self, turn_id: int) -> None:
        self._repoll.discard(turn_id)
        self._repoll_at.pop(turn_id, None)

    def count_dropped(
        self, turn_id: int, status: TurnStatus | None, error: BaseException | None
    ) -> None:
        """Count a fetch result that is dropped because another request holds the job.

        The runs change by the fetch rule (``count_answer``), the turn's state and next
        poll do not: whether to fail or stop the turn is decided on recorded fetch
        results only. Safe without the job's lock: the read and the write are one
        transaction with no await between them, a finished turn is left alone, and its
        other writers (this turn's single poll task, a cancel holding the lock) never
        undo these counts.
        """
        with self._store.transaction():
            turn = self._store.get_turn(turn_id)
            if turn is None or turn.state in TURN_DONE:
                return
            kind = answer_kind(status, error)
            if kind == NOT_SENT:
                return
            limit = self._answer_limit(error) if kind == OVERSIZED else None
            counts = count_answer(_counts_before(turn, limit), kind)
            fields: dict[str, object] = {
                "fetch_failures": counts.fetch_failures,
                "not_found_streak": counts.not_found_streak,
            }
            if kind == OVERSIZED and limit is not None and isinstance(error, ProviderError):
                fields.update(oversize_count=counts.oversized, oversize_limit=limit)
                if not turn.oversize_stopped:
                    fields["error"] = _oversize_text(
                        limit, counts.oversized, turn.vendor_id, error.message
                    )
            else:
                fields.update(_NO_OVERSIZE_RUN)
                if shows_oversize(turn.error):
                    fields["error"] = None
            self._store.update_turn(turn_id, **fields)

    def count_cancel_answer(
        self, turn_id: int, status: TurnStatus | None, error: BaseException | None
    ) -> None:
        """Count the vendor's answer to a cancel of the turn (``count_cancel``).

        Only the 404 run can change. Callers hold the job's lock; a finished turn is left
        alone.
        """
        with self._store.transaction():
            turn = self._store.get_turn(turn_id)
            if turn is None or turn.state in TURN_DONE:
                return
            counts = count_cancel(_counts_before(turn, None), answer_kind(status, error))
            if counts.not_found_streak != turn.not_found_streak:
                self._store.update_turn(turn_id, not_found_streak=counts.not_found_streak)

    def _answer_limit(self, error: BaseException | None) -> int:
        """The response limit an oversized answer was read with."""
        limit = error.response_limit if isinstance(error, ProviderError) else None
        return limit or self._settings.vendor_max_response_bytes

    def _record_status(self, turn: Turn, provider: Provider, status: TurnStatus) -> None:
        with self._store.transaction():
            job = self._store.get_job(turn.job_id)
            stale_note = job is not None and job.last_error == sanitise(
                PROVIDER_MISSING.format(name=job.provider)
            )
            # A status that was read ends every run (count_answer): failed fetches, 404
            # answers and an oversize run or stop. It also ends the note of a fetch that
            # was never sent, which changed no run.
            oversize = turn.oversize_count > 0 or shows_oversize(turn.error)
            unsent = job is not None and (job.last_error or "").startswith(_UNSENT_SHOWN)
            if turn.fetch_failures or turn.not_found_streak or stale_note or oversize or unsent:
                counts = count_answer(_counts_before(turn, None), READ)
                self._store.update_turn(
                    turn.id,
                    fetch_failures=counts.fetch_failures,
                    not_found_streak=counts.not_found_streak,
                    **_NO_OVERSIZE_RUN,
                )
                if shows_oversize(turn.error):
                    self._store.update_turn(turn.id, error=None)
                self._store.set_job_error(turn.job_id, None, self._clock())
            self.apply(turn, status)
            fresh = self._store.get_turn(turn.id)
            if fresh is None or fresh.state in TURN_DONE:
                return
            # apply() reschedules on progress; otherwise back off further.
            if fresh.next_poll_at is None or fresh.next_poll_at <= self._clock():
                self.schedule(fresh, provider, attempts=fresh.poll_attempts + 1)

    def _record_error(self, turn: Turn, provider: Provider, exc: Exception) -> None:
        """Count a failed fetch, show it on the job, and fail the turn when it keeps failing.

        The turn fails after ``poll_max_not_found`` vendor 404 answers in a row, or
        after ``poll_max_fetch_failures`` failed fetches in a row of any other kind. An
        answer over BROKER_VENDOR_MAX_RESPONSE_BYTES goes to ``_record_oversized`` before
        either limit is looked at: it is a 2xx, it ends both runs, and the vendor still
        holds the turn, so it is never failed for that. The runs change by the fetch rule
        (``count_answer``); any other outcome also ends an oversize run or stop and clears
        its note. A fetch that was never sent changes no run and is never the reason a
        turn fails, also when a lowered limit is now below a stored run: the turn is
        polled again with the backoff.
        """
        settings = self._settings
        now = self._clock()
        text = exc.message if isinstance(exc, ProviderError) else f"{type(exc).__name__}: {exc}"
        kind = answer_kind(None, exc)
        limit = self._answer_limit(exc) if kind == OVERSIZED else None
        counts = count_answer(_counts_before(turn, limit), kind)
        if isinstance(exc, ProviderError) and kind == OVERSIZED:
            self._record_oversized(turn, provider, exc, text, now, counts)
            return
        failures = counts.fetch_failures
        streak = counts.not_found_streak
        log.warning(
            "fetch failed",
            extra={"turn_id": turn.id, "error": sanitise(text), "failures": failures},
        )
        reason: str | None = None
        if kind == NOT_SENT:
            pass  # the vendor never saw this fetch
        elif streak >= settings.poll_max_not_found:
            reason = sanitise(
                f"the vendor answered 404 for this turn {streak} times in a row, so it no "
                f"longer exists there (for example past its retention period); last error: {text}"
            )
        elif failures >= settings.poll_max_fetch_failures:
            reason = sanitise(
                f"{failures} consecutive fetches of this turn failed "
                f"(BROKER_POLL_MAX_FETCH_FAILURES={settings.poll_max_fetch_failures}), so the "
                f"broker stopped polling it; the vendor may still finish it; last error: {text}"
            )
        # Another outcome between oversized answers: they are no longer in a row. A fetch
        # that was never sent is no outcome and leaves the run as it is.
        cleared: dict[str, object] = {} if kind == NOT_SENT else dict(_NO_OVERSIZE_RUN)
        if kind != NOT_SENT and shows_oversize(turn.error):
            cleared["error"] = None
        with self._store.transaction():
            if reason is not None:
                # The broker ends the turn, not the vendor: usage kept from an earlier
                # nonterminal response is interim, so the ledger never counts it as
                # confirmed.
                self._store.update_turn(
                    turn.id,
                    state=JobState.FAILED,
                    error=reason,
                    finished_at=now,
                    next_poll_at=None,
                    fetch_failures=failures,
                    not_found_streak=streak,
                    updated_at=now,
                    usage_basis=None if turn.usage is None else USAGE_INTERIM,
                    **_NO_OVERSIZE_RUN,
                )
                job = self._store.set_job_state(turn.job_id, JobState.FAILED, now, reason)
                self._webhooks.enqueue(job, JobState.FAILED, None)
                return
            self._store.update_turn(
                turn.id,
                fetch_failures=failures,
                not_found_streak=streak,
                overdue=self._overdue(turn, provider, True, now),
                updated_at=now,
                **cleared,
            )
            if kind == NOT_SENT:
                shown = sanitise(f"{_UNSENT_SHOWN}: {text}")
            else:
                shown = sanitise(f"{text} ({failures} consecutive fetch failure(s), still polling)")
            self._store.set_job_error(turn.job_id, shown, now)
            self.schedule(turn, provider, attempts=turn.poll_attempts + 1)

    def _record_oversized(
        self,
        turn: Turn,
        provider: Provider,
        exc: ProviderError,
        text: str,
        now: float,
        counts: AnswerCounts,
    ) -> None:
        """Count an answer over the limit; stop scheduling the turn when it keeps coming.

        The run is kept in the turn's columns with the limit it was read with, so a
        restart keeps it and a different limit starts it again; the error note only shows
        it. After ``OVERSIZE_STOP_AFTER`` in a row (``counts``, by ``count_answer``: any
        other fetch outcome ends the run) the turn keeps its state and vendor id but gets
        no next poll, and ``oversize_stopped`` records the stop with its limit; the turn
        and the job name the setting, the limit and the vendor id. An inbound event for
        the turn still asks for one fetch, which stops it again when the answer is still
        too large. Both the failure run and the 404 run end in both cases: an oversized
        answer is a 2xx for the vendor id, so the vendor still has the turn.
        """
        limit = self._answer_limit(exc)
        count = counts.oversized
        overdue = self._overdue(turn, provider, True, now)
        run = {
            "fetch_failures": counts.fetch_failures,
            "not_found_streak": counts.not_found_streak,
            "oversize_count": count,
            "oversize_limit": limit,
        }
        if count < OVERSIZE_STOP_AFTER:
            log.warning(
                "fetch answer over the limit, still polling",
                extra={"turn_id": turn.id, "count": count, "limit": limit},
            )
            note = _oversize_text(limit, count, turn.vendor_id, text)
            with self._store.transaction():
                self._store.update_turn(
                    turn.id,
                    error=note,
                    overdue=overdue,
                    updated_at=now,
                    oversize_stopped=False,
                    **run,
                )
                self._store.set_job_error(turn.job_id, note, now)
                self.schedule(turn, provider, attempts=turn.poll_attempts + 1)
            return
        note = sanitise(
            f"{LIMIT_NAME}={limit}: polling stopped after {count} oversized fetch answers in "
            f"a row for vendor id {turn.vendor_id}; the vendor still holds the turn; set "
            f"{LIMIT_NAME} above {limit} and restart the broker to read it; {text}"
        )
        with self._store.transaction():
            self._store.update_turn(
                turn.id,
                error=note,
                next_poll_at=None,
                overdue=overdue,
                updated_at=now,
                oversize_stopped=True,
                **run,
            )
            self._store.set_job_error(turn.job_id, note, now)
        log.warning(
            "turn no longer polled: its fetch answer is over the limit",
            extra={"turn_id": turn.id, "vendor_id": turn.vendor_id, "limit": limit},
        )

    # Dispatch

    @property
    def in_flight(self) -> int:
        """Poll tasks running now (at most ``poll_concurrency``)."""
        return len(self._tasks)

    def _free_slots(self) -> int:
        return max(0, self._settings.poll_concurrency - len(self._tasks))

    async def _guarded(self, turn: Turn) -> None:
        try:
            await self.poll_turn(turn)
        except Exception:
            log.exception("poll error", extra={"turn_id": turn.id})
            # Whatever failed, the turn waits the cap before its next try, so a
            # bug can never turn into a poll on every scan.
            try:
                fresh = self._store.get_turn(turn.id)
                if fresh is not None and fresh.state not in TURN_DONE:
                    later = self._clock() + self._settings.poll_cap_seconds
                    with self._store.transaction():
                        self._store.update_turn(turn.id, next_poll_at=later)
                        # An open request would undo the wait on the next scan.
                        self._store.clear_poll_request(turn.id)
            except Exception:
                log.exception("could not push the next poll", extra={"turn_id": turn.id})

    def _finished(self, turn_id: int, task: asyncio.Task[None]) -> None:
        if self._tasks.get(turn_id) is task:
            del self._tasks[turn_id]
        if not task.cancelled() and task.exception() is not None:
            # _guarded catches Exception; this is only a BaseException that is not a cancel.
            log.error("poll task ended abnormally", extra={"turn_id": turn_id})
        # A slot is free: the dispatcher may start the next due turn now.
        self._wake.set()

    def _start_due(
        self, now: float, limit: int, skip: frozenset[int] | set[int] = frozenset()
    ) -> list[tuple[int, asyncio.Task[None]]]:
        """Start one poll task per due turn, oldest due first, up to ``limit`` tasks.

        Turns with a task in flight, and the ``skip`` ids, are not started.
        """
        if limit <= 0:
            return []
        due = self._store.due_turns(now, limit, exclude=set(self._tasks) | skip)
        self._last_scan_at = self._clock()
        started: list[tuple[int, asyncio.Task[None]]] = []
        for turn in due:
            task = asyncio.create_task(self._guarded(turn), name=f"poll-turn-{turn.id}")
            self._tasks[turn.id] = task
            task.add_done_callback(functools.partial(self._finished, turn.id))
            started.append((turn.id, task))
        return started

    async def run_once(self) -> int:
        """Poll the turns that are due now and wait for those polls.

        For tests and callers that want one synchronous pass. It uses the
        dispatcher's own start path, so the concurrency limit and the in-flight
        exclusion hold here too. Each turn due at the start is polled at most once,
        up to ``poll_concurrency * 4`` turns. Returns the number of turns polled.
        """
        self.restore_poll_requests()
        now = self._clock()
        budget = self._settings.poll_concurrency * 4
        seen: set[int] = set()
        mine: set[asyncio.Task[None]] = set()
        exhausted = False
        try:
            while True:
                room = min(self._free_slots(), budget - len(seen))
                if room > 0 and not exhausted:
                    started = self._start_due(now, room, seen)
                    exhausted = len(started) < room
                    for turn_id, task in started:
                        seen.add(turn_id)
                        mine.add(task)
                if not mine:
                    break
                _, mine = await asyncio.wait(mine, return_when=asyncio.FIRST_COMPLETED)
        except BaseException:
            # Cancelled or failed while waiting: do not leave this pass's fetches running.
            for task in mine:
                task.cancel()
            await asyncio.gather(*mine, return_exceptions=True)
            raise
        return len(seen)

    def _sleep_for(self) -> float:
        """Seconds until the dispatcher should look again, at most ``poll_scan_seconds``."""
        scan = self._settings.poll_scan_seconds
        if not self._free_slots():
            return scan  # a finishing task sets the wake event
        earliest = self._store.next_due_at(exclude=set(self._tasks))
        if earliest is None:
            return scan
        return min(scan, max(0.0, earliest - self._clock()))

    async def run(self) -> None:
        """Dispatch due turns until cancelled; cancel and await in-flight polls on exit.

        Wakes when a poll task finishes (a slot frees), on a poke, at the earliest
        due time, and at least every ``poll_scan_seconds``.
        """
        try:
            while True:
                # Clear first, so a wake-up set while this pass works is not lost.
                self._wake.clear()
                timeout = self._settings.poll_scan_seconds
                try:
                    self.restore_poll_requests()
                    self._start_due(self._clock(), self._free_slots())
                    # All slots busy is a completed scan too: the dispatcher is alive.
                    self._last_scan_at = self._clock()
                    timeout = self._sleep_for()
                except Exception:
                    log.exception("poller loop error")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wake.wait(), timeout=timeout)
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        """Cancel every poll task in flight and wait until they have ended.

        A cancelled fetch records nothing; its turn stays due and is polled
        again after the restart. Safe to call more than once.
        """
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    # Progress for GET /health

    def progress(self, *, with_counts: bool = True) -> Progress:
        """Dispatcher liveness and counts. Raises ``sqlite3.Error`` when counts fail.

        Counts come from a snapshot refreshed at most every ``PROGRESS_TTL_SECONDS``,
        so a caller without a token cannot make the broker run the queries often. A
        failed attempt is kept for the same time: until it expires every call raises
        again without querying.
        """
        now = self._clock()
        since = self._last_scan_at if self._last_scan_at is not None else self._started_at
        stalled = now - since > stall_threshold(self._settings)
        age = None if self._last_scan_at is None else max(0.0, now - self._last_scan_at)
        counts: _Counts | None = None
        if with_counts:
            counts = self._counts
            if counts is None or not 0 <= now - counts.taken_at < PROGRESS_TTL_SECONDS:
                failed = self._counts_failed_at
                if failed is not None and 0 <= now - failed < PROGRESS_TTL_SECONDS:
                    raise sqlite3.OperationalError("count queries failed recently")
                try:
                    counts = self._read_counts(now)
                except Exception:
                    self._counts_failed_at = now
                    raise
                self._counts = counts
                self._counts_failed_at = None
        oldest = None
        if counts is not None and counts.oldest_overdue_at is not None:
            oldest = max(0.0, now - counts.oldest_overdue_at)
        return Progress(
            last_scan_age_seconds=age,
            in_flight=len(self._tasks),
            due=counts.due if counts is not None else None,
            overdue=counts.overdue if counts is not None else None,
            oldest_overdue_seconds=oldest,
            webhook_queue=counts.webhook_queue if counts is not None else None,
            stalled=stalled,
        )

    def _read_counts(self, now: float) -> _Counts:
        scales = {name: p.time_scale for name, p in self._providers.items()}
        overdue, oldest = self._store.overdue_turn_stats(
            now, self._settings.overdue_grace_seconds, scales
        )
        return _Counts(
            taken_at=now,
            due=self._store.count_due_turns(now),
            overdue=overdue,
            oldest_overdue_at=oldest,
            webhook_queue=self._store.count_pending_deliveries(),
        )
