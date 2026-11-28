"""Broker job states and the allowed transitions between them."""

from __future__ import annotations

from enum import StrEnum


class JobState(StrEnum):
    # Broker only: stored before the vendor create call, so no submit goes unrecorded.
    SUBMITTING = "submitting"
    QUEUED = "queued"
    IN_PROGRESS = "in_progress"
    REQUIRES_ACTION = "requires_action"
    # Google only: the turn stopped and can be resumed with a continuation token.
    REQUIRES_CONTINUATION = "requires_continuation"
    COMPLETED = "completed"
    INCOMPLETE = "incomplete"
    FAILED = "failed"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"


class IllegalTransition(ValueError):
    def __init__(self, current: JobState, new: JobState) -> None:
        super().__init__(f"illegal state transition {current} -> {new}")
        self.current = current
        self.new = new


S = JobState

# States where the vendor is still working and the poller keeps fetching.
ACTIVE: frozenset[JobState] = frozenset({S.QUEUED, S.IN_PROGRESS, S.CANCELLING})

# States where the broker waits for the caller (continue) or nothing more happens.
FINAL: frozenset[JobState] = frozenset({S.COMPLETED, S.INCOMPLETE, S.FAILED, S.CANCELLED})

# States that end a turn: no more polling for that turn.
TURN_DONE: frozenset[JobState] = FINAL | {S.REQUIRES_ACTION, S.REQUIRES_CONTINUATION}

# States from which POST /jobs/{id}/continue may start a new turn.
CONTINUABLE: frozenset[JobState] = frozenset(
    {S.REQUIRES_ACTION, S.REQUIRES_CONTINUATION, S.COMPLETED}
)

# States in which a cancel is forwarded to the vendor.
CANCELLABLE: frozenset[JobState] = frozenset({S.QUEUED, S.IN_PROGRESS})

_OUTCOMES: frozenset[JobState] = TURN_DONE

TRANSITIONS: dict[JobState, frozenset[JobState]] = {
    # The vendor accepted the create (queued) or refused it, or the outcome is unknown (failed).
    S.SUBMITTING: frozenset({S.QUEUED, S.FAILED}),
    # The vendor can jump from queued straight to any outcome between two polls.
    S.QUEUED: frozenset({S.IN_PROGRESS, S.CANCELLING} | _OUTCOMES),
    S.IN_PROGRESS: frozenset({S.CANCELLING} | _OUTCOMES),
    # A cancel can lose the race against completion, so every outcome is possible.
    S.CANCELLING: _OUTCOMES,
    # Continue starts a new turn on the same job.
    S.REQUIRES_ACTION: frozenset({S.QUEUED}),
    S.REQUIRES_CONTINUATION: frozenset({S.QUEUED}),
    S.COMPLETED: frozenset({S.QUEUED}),
    S.INCOMPLETE: frozenset(),
    S.FAILED: frozenset(),
    S.CANCELLED: frozenset(),
}


def can_transition(current: JobState, new: JobState) -> bool:
    return new in TRANSITIONS[current]


def transition(current: JobState, new: JobState) -> JobState:
    """Return ``new`` if the move is allowed, else raise ``IllegalTransition``."""
    if not can_transition(current, new):
        raise IllegalTransition(current, new)
    return new
