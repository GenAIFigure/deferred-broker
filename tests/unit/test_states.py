import itertools

import pytest

from deferred_broker.states import (
    CONTINUABLE,
    FINAL,
    TRANSITIONS,
    IllegalTransition,
    JobState,
    transition,
)

S = JobState

ALLOWED = {
    (S.SUBMITTING, S.QUEUED),
    (S.SUBMITTING, S.FAILED),
    (S.QUEUED, S.IN_PROGRESS),
    (S.QUEUED, S.CANCELLING),
    (S.QUEUED, S.REQUIRES_ACTION),
    (S.QUEUED, S.REQUIRES_CONTINUATION),
    (S.QUEUED, S.COMPLETED),
    (S.QUEUED, S.INCOMPLETE),
    (S.QUEUED, S.FAILED),
    (S.QUEUED, S.CANCELLED),
    (S.IN_PROGRESS, S.CANCELLING),
    (S.IN_PROGRESS, S.REQUIRES_ACTION),
    (S.IN_PROGRESS, S.REQUIRES_CONTINUATION),
    (S.IN_PROGRESS, S.COMPLETED),
    (S.IN_PROGRESS, S.INCOMPLETE),
    (S.IN_PROGRESS, S.FAILED),
    (S.IN_PROGRESS, S.CANCELLED),
    (S.CANCELLING, S.REQUIRES_ACTION),
    (S.CANCELLING, S.REQUIRES_CONTINUATION),
    (S.CANCELLING, S.COMPLETED),
    (S.CANCELLING, S.INCOMPLETE),
    (S.CANCELLING, S.FAILED),
    (S.CANCELLING, S.CANCELLED),
    (S.REQUIRES_ACTION, S.QUEUED),
    (S.REQUIRES_CONTINUATION, S.QUEUED),
    (S.COMPLETED, S.QUEUED),
}


def test_table_matches_the_documented_list():
    table = {(a, b) for a, targets in TRANSITIONS.items() for b in targets}
    assert table == ALLOWED


@pytest.mark.parametrize("pair", sorted(ALLOWED))
def test_every_allowed_transition(pair):
    current, new = pair
    assert transition(current, new) is new


DISALLOWED = sorted(set(itertools.product(S, S)) - ALLOWED)


@pytest.mark.parametrize("pair", DISALLOWED)
def test_every_disallowed_pair_raises(pair):
    current, new = pair
    with pytest.raises(IllegalTransition):
        transition(current, new)


def test_counts():
    assert len(ALLOWED) + len(DISALLOWED) == len(S) ** 2


def test_final_states_have_no_exit_except_completed_continue():
    for state in FINAL:
        exits = TRANSITIONS[state]
        assert exits == ({S.QUEUED} if state in CONTINUABLE else set())


def test_submitting_is_neither_polled_nor_final():
    from deferred_broker.states import ACTIVE, CANCELLABLE, TURN_DONE

    assert S.SUBMITTING not in ACTIVE | FINAL | TURN_DONE | CONTINUABLE | CANCELLABLE
