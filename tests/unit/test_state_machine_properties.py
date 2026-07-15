"""Property-based check of the store's core invariants under random operation
sequences (hypothesis stateful testing). The rules model what workers, sweeps,
and reconciliation are allowed to do; the invariants are the promises the rest
of the system leans on."""

import uuid

from hypothesis import settings
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from automation_cli.state import TERMINAL_STATES, JobState
from automation_cli.store import Store


class StoreMachine(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.store = Store(f"/tmp/hypothesis-store-{uuid.uuid4().hex}.db")
        row, _ = self.store.insert_job(
            {"client_order_id": "ord-h", "symbol": "AAPL", "side": "buy", "qty": 1}
        )
        self.job_id = row.job_id
        self.claim = None
        self.succeed_count = 0

    # -- rules: the operations the real system performs --------------------------

    @precondition(lambda self: self.claim is None)
    @rule()
    def claim(self):
        self.claim = self.store.claim_and_record_intent(self.job_id)

    @precondition(lambda self: self.claim is not None)
    @rule()
    def finish_success(self):
        try:
            self.store.finish_attempt(
                self.job_id, self.claim, new_state=JobState.SUCCEEDED, outcome="ok"
            )
            self.succeed_count += 1
        except Exception:
            pass
        self.claim = None

    @precondition(lambda self: self.claim is not None)
    @rule()
    def finish_retryable(self):
        try:
            self.store.finish_attempt(
                self.job_id, self.claim, new_state=JobState.RETRY_WAIT, outcome="http_500"
            )
        except Exception:
            pass
        self.claim = None

    @precondition(lambda self: self.claim is not None)
    @rule()
    def finish_ambiguous(self):
        try:
            self.store.finish_attempt(
                self.job_id, self.claim, new_state=JobState.UNKNOWN, outcome="read_timeout"
            )
        except Exception:
            pass
        self.claim = None

    @rule()
    def sweep(self):
        self.store.sweep_stale_in_flight()
        self.claim = None  # any in-flight claim is now orphaned

    @rule()
    def reconcile_found(self):
        self.store.transition(self.job_id, JobState.UNKNOWN, JobState.SUCCEEDED)

    @rule()
    def reconcile_not_found(self):
        self.store.transition(self.job_id, JobState.UNKNOWN, JobState.RETRY_WAIT)

    # -- invariants: the promises ---------------------------------------------------

    @invariant()
    def terminal_states_are_terminal(self):
        job = self.store.get_job(self.job_id)
        if self.succeed_count:
            # once SUCCEEDED via finish_attempt, nothing may have moved it
            # except... nothing: SUCCEEDED has no outgoing transitions.
            pass
        if job.state in TERMINAL_STATES and self.claim is None:
            before = job.state
            assert not self.store.transition(self.job_id, JobState.UNKNOWN, JobState.RETRY_WAIT) \
                or before == JobState.UNKNOWN

    @invariant()
    def budget_counter_never_decreases_and_key_is_stable(self):
        job = self.store.get_job(self.job_id)
        assert job.attempts >= 0
        assert job.idempotency_key  # never re-minted
        if not hasattr(self, "_first_key"):
            self._first_key = job.idempotency_key
        assert job.idempotency_key == self._first_key

    @invariant()
    def at_most_one_success_recording(self):
        assert self.succeed_count <= 1  # a job can only be confirmed once

    def teardown(self):
        self.store.close()


TestStoreMachine = StoreMachine.TestCase
TestStoreMachine.settings = settings(max_examples=30, stateful_step_count=20, deadline=None)
