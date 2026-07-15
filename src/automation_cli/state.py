"""Job lifecycle state machine.

Every state change in the system goes through `assert_transition` — there is no
other way a job row changes state. The mermaid diagram in the README uses these
exact state names; if you rename one here, rename it there.
"""

from enum import StrEnum


class JobState(StrEnum):
    PENDING = "PENDING"                    # row + idempotency key committed; no network attempt yet
    IN_FLIGHT = "IN_FLIGHT"                # claimed by a worker; attempt intent committed pre-send
    RETRY_WAIT = "RETRY_WAIT"              # definite retryable failure; next_attempt_at scheduled
    UNKNOWN = "UNKNOWN"                    # request may have been processed; outcome unconfirmed
    SUCCEEDED = "SUCCEEDED"                # 2xx + parseable body + echoed key verified (terminal)
    FAILED_PERMANENT = "FAILED_PERMANENT"  # non-retryable or budget exhausted (terminal)


TERMINAL_STATES = frozenset({JobState.SUCCEEDED, JobState.FAILED_PERMANENT})

# The allow-set. A transition not listed here is a bug, not a policy choice.
VALID_TRANSITIONS: frozenset[tuple[JobState, JobState]] = frozenset(
    {
        (JobState.PENDING, JobState.IN_FLIGHT),         # CAS claim
        (JobState.IN_FLIGHT, JobState.SUCCEEDED),       # confirmed success
        (JobState.IN_FLIGHT, JobState.RETRY_WAIT),      # definite retryable (500/connect/429)
        (JobState.IN_FLIGHT, JobState.UNKNOWN),         # ambiguous outcome — never blind-retried
        (JobState.IN_FLIGHT, JobState.FAILED_PERMANENT),
        (JobState.RETRY_WAIT, JobState.IN_FLIGHT),      # CAS claim (same idempotency key)
        (JobState.RETRY_WAIT, JobState.FAILED_PERMANENT),  # attempts exhausted, reconcile agreed
        (JobState.RETRY_WAIT, JobState.SUCCEEDED),      # attempts exhausted, final reconcile
                                                        # found it completed (500-after-effect)
        (JobState.UNKNOWN, JobState.SUCCEEDED),         # reconcile: server has it
        (JobState.UNKNOWN, JobState.RETRY_WAIT),        # reconcile: trusted 404 — safe to resend
        (JobState.UNKNOWN, JobState.FAILED_PERMANENT),  # reconcile: server says failed/rejected
    }
)


class IllegalTransition(Exception):
    def __init__(self, src: JobState, dst: JobState):
        super().__init__(f"illegal state transition {src} -> {dst}")
        self.src = src
        self.dst = dst


def assert_transition(src: JobState, dst: JobState) -> None:
    if (src, dst) not in VALID_TRANSITIONS:
        raise IllegalTransition(src, dst)
