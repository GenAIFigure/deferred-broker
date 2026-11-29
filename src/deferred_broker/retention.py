"""Retention: purge finished jobs, their turns and webhook records after a set age.

Off unless ``BROKER_RETENTION_DAYS`` is set. The savings ledger is never purged, so
``GET /savings`` gives the same answer before and after a purge.

``Checkpointer`` runs whether retention is on or not: a purge and the version 7 sweep of
stored tool credentials both leave a pending checkpoint, and the erased content stays in
the database files until a checkpoint succeeds.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable

from deferred_broker.config import Settings
from deferred_broker.logging import get_logger
from deferred_broker.store import Store

log = get_logger(__name__)

DAY_SECONDS = 86400.0
# The first purge waits a little, so it does not compete with the startup sweeps.
FIRST_RUN_DELAY_SECONDS = 30.0
# Pause between batches, so requests and the poller run in between.
BATCH_PAUSE_SECONDS = 0.05
# How often a pending checkpoint is tried again while another connection blocks it.
CHECKPOINT_RETRY_SECONDS = 30.0


class Retention:
    """Runs the purge on the event loop, one synchronous batch at a time.

    On the loop, a batch cannot interleave with a request: /continue and /cancel load
    the job and write its new turn under the per-job lock with no await in between,
    and ``skip`` (``JobLocks.is_busy``) leaves every job whose lock is held or waited
    for alone.
    """

    def __init__(
        self,
        store: Store,
        settings: Settings,
        *,
        clock: Callable[[], float] = time.time,
        first_delay: float = FIRST_RUN_DELAY_SECONDS,
        skip: Callable[[str], bool] | None = None,
    ) -> None:
        self._store = store
        self._settings = settings
        self._clock = clock
        self._first_delay = first_delay
        self._skip = skip

    @property
    def enabled(self) -> bool:
        return self._settings.retention_days is not None

    def cutoff(self) -> float | None:
        """Jobs last updated before this instant are old enough to purge."""
        days = self._settings.retention_days
        return None if days is None else self._clock() - days * DAY_SECONDS

    def purge_once(self) -> int:
        """Every batch at once, without yielding (tests and direct calls)."""
        cutoff = self.cutoff()
        if cutoff is None:
            return 0
        purged = self._store.purge_finished(cutoff, self._settings.purge_batch, skip=self._skip)
        self._finish(purged)
        return purged

    async def run_once(self) -> int:
        """One purge on the loop, yielding between batches; returns the jobs deleted.

        A cancel can only land on the pause between batches, never inside a batch's
        transaction, so a shutdown leaves no batch half done.
        """
        cutoff = self.cutoff()
        if cutoff is None:
            return 0
        batch = self._settings.purge_batch
        purged = 0
        while True:
            # Synchronous on purpose: no await between the lock check and the delete.
            deleted = self._store.purge_batch(cutoff, batch, skip=self._skip)
            purged += deleted
            if deleted < batch:
                break
            await asyncio.sleep(BATCH_PAUSE_SECONDS)
        self._finish(purged)
        return purged

    def _finish(self, purged: int) -> None:
        log.info("retention purge done", extra={"jobs_purged": purged})
        # secure_delete zeroes the freed space, but in WAL mode the purged content stays
        # in the main file and in older -wal frames until a checkpoint resets the log.
        # Every batch that deleted rows left a pending row in the database, so a sweep
        # that deletes nothing still checkpoints after a stop or a busy checkpoint, until
        # one succeeds. On the loop on purpose: the checkpoint never waits for a reader.
        if purged or self._store.checkpoint_pending():
            busy, frames, checkpointed = self._store.checkpoint_truncate()
            log.debug(
                "retention checkpoint done",
                extra={"busy": busy, "wal_frames": frames, "checkpointed_frames": checkpointed},
            )
            if busy:
                log.warning(
                    "retention checkpoint blocked by another database connection; "
                    "purged content may remain in the database files until a later sweep",
                    extra={"wal_frames": frames, "checkpointed_frames": checkpointed},
                )

    async def run(self) -> None:
        if not self.enabled:
            return
        await asyncio.sleep(self._first_delay)
        while True:
            try:
                await self.run_once()
            except Exception:
                log.exception("retention purge error")
            await asyncio.sleep(self._settings.purge_interval_seconds)


class Checkpointer:
    """Truncates the WAL while a pending checkpoint is recorded, independent of retention.

    A retention batch that deleted rows and a version 7 sweep that rewrote tool
    declarations each commit a pending row with their writes. Until
    ``wal_checkpoint(TRUNCATE)`` succeeds, the old content can remain in the main file
    and in older -wal frames. Retention only checkpoints while it runs, and the startup
    sweep only when it rewrote rows, so a blocked or interrupted checkpoint was left
    behind when retention is off or the next start had nothing to rewrite. The broker
    calls ``service`` once at startup and ``run`` keeps trying every
    ``CHECKPOINT_RETRY_SECONDS`` until it succeeds. Each attempt is synchronous on the
    event loop and gives up at once when another connection blocks it
    (``Store.checkpoint_truncate``); with nothing pending it is one small read.
    """

    def __init__(self, store: Store, *, interval: float | None = None) -> None:
        self._store = store
        # Read when built, so a test can shorten the module constant.
        self._interval = CHECKPOINT_RETRY_SECONDS if interval is None else interval

    def service(self) -> bool:
        """One checkpoint if one is pending; True when nothing is pending afterwards."""
        if not self._store.checkpoint_pending():
            return True
        busy, frames, checkpointed = self._store.checkpoint_truncate()
        if busy:
            log.warning(
                "pending checkpoint blocked by another database connection; purged or "
                "redacted content may remain in the database files until a later attempt",
                extra={"wal_frames": frames, "checkpointed_frames": checkpointed},
            )
            return False
        log.info("pending checkpoint done", extra={"wal_frames": frames})
        return True

    async def run(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            try:
                self.service()
            except Exception:
                log.exception("checkpoint error")
