"""Process exit codes. The single source of truth — README and --help render this table.

Precedence for a finished run: UNKNOWN_OUTCOME > FAILED_PERMANENT > INCOMPLETE > OK.
"We don't know whether the action happened" outranks "we know it failed" — a known
failure is safe to act on, an unknown outcome needs an operator. And a job that is
still non-terminal (e.g. held by another process, or stuck from a crashed run that
was never resumed) must never be reported as success.
"""

from enum import IntEnum


class ExitCode(IntEnum):
    OK = 0                # every job reached SUCCEEDED
    INTERNAL_ERROR = 1    # unexpected error, service unreachable at preflight, or run lock held
    USAGE_ERROR = 2       # bad arguments / configuration (argparse uses 2 natively)
    FAILED_PERMANENT = 3  # at least one job is FAILED_PERMANENT (non-retryable or budget exhausted)
    UNKNOWN_OUTCOME = 4   # at least one job is still UNKNOWN after reconciliation was attempted
    INCOMPLETE = 5        # at least one job is still non-terminal (run `status`, then `resume`)
    INTERRUPTED = 130     # SIGINT/SIGTERM; state is committed, `resume` continues the run


_TERMINAL = {"SUCCEEDED", "FAILED_PERMANENT", "UNKNOWN"}


def for_states(states: list[str]) -> ExitCode:
    """Map the final job states of a run to the process exit code."""
    if any(s == "UNKNOWN" for s in states):
        return ExitCode.UNKNOWN_OUTCOME
    if any(s == "FAILED_PERMANENT" for s in states):
        return ExitCode.FAILED_PERMANENT
    if any(s not in _TERMINAL for s in states):
        return ExitCode.INCOMPLETE  # PENDING / IN_FLIGHT / RETRY_WAIT: not done is not success
    return ExitCode.OK
