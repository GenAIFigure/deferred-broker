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
import sqlite3
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass

from deferred_broker.config import Settings
from deferred_broker.logging import get_logger, sanitise
from deferred_broker.pricing import USAGE_FINAL, USAGE_INTERIM
from deferred_broker.providers.base import Provider, ProviderError, TurnStatus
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
FOLLOWUP_UNKNOWN = (
    "a follow-up turn was being created when the broker stopped; the vendor may have "
    "started and billed it, but the broker does not track it; check the vendor console "
    "before you continue again, with after_turn set to the seq of that failed turn"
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
        # Turns an inbound event asked to poll while their job's lock was busy (a cancel or
        # a follow-up create in flight): the lock holder may reschedule the turn, so the
        # dispatcher asks again once the lock is free (``_apply_pokes``).
        self._poked: set[int] = set()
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
        when = self._clock() + self.delay(attempts, turn.target_hours, provider.time_scale)
        self._store.update_turn(turn.id, next_poll_at=when, poll_attempts=attempts)

    def request_poll(self, turn: Turn) -> bool:
        """Ask for a fetch of this turn now (inbound webhook); never waits for the job's lock.

        Payload content is never trusted: the fetch reads the state from the vendor. The
        request is stored as ``next_poll_at = now``, so a restart still polls the turn
        first, and requests coalesce: several before the fetch make one fetch. It does
        not wait for the job's lock, which a cancel or a follow-up create may hold for up
        to its own time limit, so an inbound delivery is acknowledged at once. Returns
        False when the turn is finished or gone.
        """
        current = self._store.get_turn(turn.id)
        if current is None or current.state in TURN_DONE:
            return False
        if current.id in self._in_flight:
            # The fetch in flight may have left the vendor before this event.
            self._repoll.add(current.id)
        if self.locks.is_busy(current.job_id):
            self._poked.add(current.id)
        self._store.update_turn(current.id, next_poll_at=self._clock())
        self._wake.set()
        return True

    async def poke(self, turn: Turn) -> None:
        """``request_poll`` for callers that await it; returns at once."""
        self.request_poll(turn)

    def _apply_pokes(self) -> None:
        """Ask again for the polls requested while the job's lock was busy, once it is free."""
        if not self._poked:
            return
        now = self._clock()
        for turn_id in sorted(self._poked):
            turn = self._store.get_turn(turn_id)
            if turn is None or turn.state in TURN_DONE:
                self._poked.discard(turn_id)
                continue
            if self.locks.is_busy(turn.job_id):
                continue  # still busy: try on the next scan
            self._poked.discard(turn_id)
            if turn_id in self._in_flight:
                self._repoll.add(turn_id)
            elif turn.next_poll_at is None or turn.next_poll_at > now:
                self._store.update_turn(turn_id, next_poll_at=now)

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
        """Mirror finished turns on jobs a stop left active, and queue their webhooks.

        Call at startup, after ``fail_stale_submits``. Returns the number of jobs fixed.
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
        # unless the adapter knows better (Google failures). Recorded with the usage, so
        # a later local failure of the turn leaves interim usage marked as interim.
        basis: str | None = None
        if status.usage is not None:
            basis = (status.usage_basis or USAGE_FINAL) if done else USAGE_INTERIM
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
                # A poke that came in during the fetch still asks for a poll now; it is
                # cleared here, or it would stay in _repoll for good.
                poked = turn.id in self._repoll
                self._repoll.discard(turn.id)
                soon = 0.0 if poked else self._settings.poll_start_seconds
                self._store.update_turn(turn.id, next_poll_at=self._clock() + soon)
                if poked:
                    self._wake.set()
                return
            async with self.locks.hold(turn.job_id):
                self._in_flight.discard(turn.id)
                fresh = self._store.get_turn(turn.id)
                # Re-check under the lock: a cancel may have ended the turn meanwhile.
                if fresh is None or fresh.state in TURN_DONE:
                    self._repoll.discard(turn.id)
                    return
                if status is not None:
                    self._record_status(fresh, provider, status)
                elif error is not None:
                    self._record_error(fresh, provider, error)
                if turn.id in self._repoll:
                    self._repoll.discard(turn.id)
                    again = self._store.get_turn(turn.id)
                    if again is not None and again.state not in TURN_DONE:
                        self._store.update_turn(turn.id, next_poll_at=self._clock())
                        self._wake.set()
        finally:
            self._in_flight.discard(turn.id)

    def _record_status(self, turn: Turn, provider: Provider, status: TurnStatus) -> None:
        with self._store.transaction():
            job = self._store.get_job(turn.job_id)
            stale_note = job is not None and job.last_error == sanitise(
                PROVIDER_MISSING.format(name=job.provider)
            )
            if turn.fetch_failures or turn.not_found_streak or stale_note:
                self._store.update_turn(turn.id, fetch_failures=0, not_found_streak=0)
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
        answer over BROKER_VENDOR_MAX_RESPONSE_BYTES is not counted: it is the same on
        every fetch until the operator raises the limit, and the vendor still holds the
        turn, so the turn stays polled at the backoff rate and is read once it fits.
        """
        settings = self._settings
        now = self._clock()
        text = exc.message if isinstance(exc, ProviderError) else f"{type(exc).__name__}: {exc}"
        not_found = isinstance(exc, ProviderError) and exc.status_code == 404
        oversized = isinstance(exc, ProviderError) and exc.oversized
        failures = turn.fetch_failures + (0 if oversized else 1)
        streak = turn.not_found_streak + 1 if not_found else 0
        log.warning(
            "fetch failed",
            extra={"turn_id": turn.id, "error": sanitise(text), "failures": failures},
        )
        reason: str | None = None
        if streak >= settings.poll_max_not_found:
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
        with self._store.transaction():
            if reason is not None:
                # The broker ends the turn, not the vendor: usage kept from an earlier
                # nonterminal response is interim, also on a turn from before 1.3 that
                # has no usage_basis yet, so the ledger never counts it as confirmed.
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
            )
            shown = sanitise(
                f"{text} (still polling)"
                if oversized
                else f"{text} ({failures} consecutive fetch failure(s), still polling)"
            )
            self._store.set_job_error(turn.job_id, shown, now)
            self.schedule(turn, provider, attempts=turn.poll_attempts + 1)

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
                    self._store.update_turn(turn.id, next_poll_at=later)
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
        self._apply_pokes()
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
                    self._apply_pokes()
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
