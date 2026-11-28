"""Polls vendor turns that are still running, with per-turn backoff.

All state lives in SQLite, so a restarted broker resumes where it stopped.
Mutations of one job (continue, cancel, applying a fetched status, an
inbound poke) are serialised by a per-job asyncio lock. The lock is
process-local, which is one reason the broker runs as a single process.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import AsyncIterator, Callable

from deferred_broker.config import Settings
from deferred_broker.logging import get_logger, sanitise
from deferred_broker.providers.base import Provider, ProviderError, TurnStatus
from deferred_broker.states import TURN_DONE, JobState, can_transition
from deferred_broker.store import Store, Turn
from deferred_broker.webhooks import WebhookQueue

log = get_logger(__name__)

# A job left in `submitting` this long died with the process that was submitting it.
SUBMIT_STALE_SECONDS = 300.0
SUBMIT_UNKNOWN = "submit outcome unknown; check the vendor console"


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

    def delay(self, attempts: int, target_hours: float, time_scale: float) -> float:
        """Seconds until the next poll.

        The first delay grows with the window (``poll_window_fraction`` of it),
        so an 8h turn is not polled every few seconds. Later delays grow by
        ``poll_factor`` up to the cap. Jitter keeps 50 to 100 percent of it.
        """
        s = self._settings
        base = max(s.poll_start_seconds, target_hours * 3600 * s.poll_window_fraction)
        cap = max(s.poll_cap_seconds, base)
        raw = min(cap, base * s.poll_factor**attempts)
        return raw * (0.5 + 0.5 * self._rand()) / time_scale

    def schedule(self, turn: Turn, provider: Provider, attempts: int = 0) -> None:
        when = self._clock() + self.delay(attempts, turn.target_hours, provider.time_scale)
        self._store.update_turn(turn.id, next_poll_at=when, poll_attempts=attempts)

    async def poke(self, turn: Turn) -> None:
        """Poll this turn now (inbound webhook). Payload content is never trusted."""
        async with self.locks.hold(turn.job_id):
            fresh = self._store.get_turn(turn.id)
            if fresh is None or fresh.state in TURN_DONE:
                return
            if fresh.id in self._in_flight:
                # The fetch in flight may have left the vendor before this event.
                self._repoll.add(fresh.id)
            self._store.update_turn(fresh.id, next_poll_at=self._clock())
        self._wake.set()

    def fail_stale_submits(self) -> int:
        now = self._clock()
        count = self._store.fail_stale_submitting(now - SUBMIT_STALE_SECONDS, now, SUBMIT_UNKNOWN)
        if count:
            log.warning("jobs left in submitting marked failed", extra={"jobs": count})
        return count

    def _overdue(self, turn: Turn, provider: Provider | None, running: bool, now: float) -> bool:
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
        self._store.update_turn(
            turn.id,
            state=status.state,
            vendor_status=status.vendor_status,
            output_text=status.output_text,
            tool_calls=list(status.tool_calls),
            usage=status.usage,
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
        provider = self._providers.get(self._job_provider(turn))
        if provider is None or turn.vendor_id is None:
            # Provider disabled since submit: check again later, slowly.
            self._store.update_turn(
                turn.id, next_poll_at=self._clock() + self._settings.poll_cap_seconds
            )
            return
        self._in_flight.add(turn.id)
        try:
            status: TurnStatus | None = None
            error: Exception | None = None
            try:
                status = await provider.fetch(turn.vendor_id)
            except Exception as exc:
                error = exc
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
        if turn.fetch_failures or turn.not_found_streak:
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
        """Count a failed fetch, show it on the job, and fail the turn on repeated 404s."""
        now = self._clock()
        text = exc.message if isinstance(exc, ProviderError) else f"{type(exc).__name__}: {exc}"
        not_found = isinstance(exc, ProviderError) and exc.status_code == 404
        failures = turn.fetch_failures + 1
        streak = turn.not_found_streak + 1 if not_found else 0
        log.warning(
            "fetch failed",
            extra={"turn_id": turn.id, "error": sanitise(text), "failures": failures},
        )
        if streak >= self._settings.poll_max_not_found:
            reason = sanitise(
                f"the vendor answered 404 for this turn {streak} times in a row, so it no "
                f"longer exists there (for example past its retention period); last error: {text}"
            )
            self._store.update_turn(
                turn.id,
                state=JobState.FAILED,
                error=reason,
                finished_at=now,
                next_poll_at=None,
                fetch_failures=failures,
                not_found_streak=streak,
                updated_at=now,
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
        shown = sanitise(f"{text} ({failures} consecutive fetch failure(s), still polling)")
        self._store.set_job_error(turn.job_id, shown, now)
        self.schedule(turn, provider, attempts=turn.poll_attempts + 1)

    async def run_once(self) -> int:
        limit = self._settings.poll_concurrency * 4
        due = self._store.due_turns(self._clock(), limit)
        semaphore = asyncio.Semaphore(self._settings.poll_concurrency)

        async def guarded(turn: Turn) -> None:
            async with semaphore:
                try:
                    await self.poll_turn(turn)
                except Exception:
                    log.exception("poll error", extra={"turn_id": turn.id})

        await asyncio.gather(*(guarded(t) for t in due))
        return len(due)

    async def run(self) -> None:
        while True:
            # Clear first, so a wake-up set while run_once works is not lost.
            self._wake.clear()
            try:
                self.fail_stale_submits()
                await self.run_once()
            except Exception:
                log.exception("poller loop error")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), timeout=self._settings.poll_scan_seconds)
