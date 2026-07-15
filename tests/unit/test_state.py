import pytest

from automation_cli.state import (
    TERMINAL_STATES,
    VALID_TRANSITIONS,
    IllegalTransition,
    JobState,
    assert_transition,
)


def test_every_declared_transition_is_allowed():
    for src, dst in VALID_TRANSITIONS:
        assert_transition(src, dst)  # must not raise


@pytest.mark.parametrize(
    ("src", "dst"),
    [
        (JobState.PENDING, JobState.SUCCEEDED),      # cannot succeed without an attempt
        (JobState.PENDING, JobState.UNKNOWN),        # nothing was sent; nothing can be unknown
        (JobState.UNKNOWN, JobState.IN_FLIGHT),      # UNKNOWN must reconcile, never resend directly
        (JobState.SUCCEEDED, JobState.IN_FLIGHT),    # terminal means terminal
        (JobState.SUCCEEDED, JobState.PENDING),
        (JobState.FAILED_PERMANENT, JobState.RETRY_WAIT),
        (JobState.RETRY_WAIT, JobState.UNKNOWN),     # only a sent attempt can produce UNKNOWN
    ],
)
def test_illegal_transitions_raise(src, dst):
    with pytest.raises(IllegalTransition):
        assert_transition(src, dst)


def test_terminal_states_have_no_exits():
    for src, _dst in VALID_TRANSITIONS:
        assert src not in TERMINAL_STATES
