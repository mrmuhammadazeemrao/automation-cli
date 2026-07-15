import sqlite3
import stat
import threading

import pytest

from automation_cli.state import IllegalTransition, JobState
from automation_cli.store import StaleClaimError, Store


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / "state.db")


ORDER = {"client_order_id": "ord-1", "symbol": "AAPL", "side": "buy", "qty": 10}


def test_same_order_id_same_payload_is_a_duplicate(store):
    row1, first = store.insert_job(ORDER)
    row2, second = store.insert_job(dict(ORDER))
    assert first == "inserted" and second == "duplicate"
    assert row1.job_id == row2.job_id
    assert row1.idempotency_key == row2.idempotency_key


def test_same_order_id_different_payload_is_a_conflict(store):
    _, first = store.insert_job(ORDER)
    row, second = store.insert_job({**ORDER, "qty": 99})
    assert first == "inserted" and second == "conflict"
    # The original row is untouched; the conflicting payload was NOT recorded.
    assert '"qty":10' in row.payload_json


def test_two_identical_orders_with_different_ids_are_two_jobs(store):
    """Payload equality is NOT identity: two intentionally identical orders
    must both execute."""
    _, first = store.insert_job({**ORDER, "client_order_id": "ord-A"})
    _, second = store.insert_job({**ORDER, "client_order_id": "ord-B"})
    assert first == second == "inserted"
    assert len(store.all_jobs()) == 2


def test_key_order_in_payload_does_not_defeat_dedupe(store):
    _, first = store.insert_job({"client_order_id": "x", "symbol": "X", "side": "buy", "qty": 1})
    _, second = store.insert_job({"qty": 1, "side": "buy", "symbol": "X", "client_order_id": "x"})
    assert first == "inserted" and second == "duplicate"  # canonical JSON, not raw text


def test_unique_constraints_enforced_by_database(store):
    row, _ = store.insert_job(ORDER)
    with pytest.raises(sqlite3.IntegrityError):
        store._conn().execute(
            "INSERT INTO jobs (job_id, client_order_id, idempotency_key, payload_json,"
            " payload_hash, state, created_at, updated_at)"
            " VALUES ('x', 'other', ?, '{}', 'h', 'PENDING', 't', 't')",
            (row.idempotency_key,),
        )


def test_state_file_is_private(store):
    mode = stat.S_IMODE(__import__("os").stat(store.path).st_mode)
    assert mode == 0o600  # order data must not be world-readable


def test_claim_writes_intent_before_any_network_io(store):
    row, _ = store.insert_job(ORDER)
    claim = store.claim_and_record_intent(row.job_id, run_id="r1")
    assert claim.attempt_no == 1
    job = store.get_job(row.job_id)
    assert job.state == JobState.IN_FLIGHT
    (attempt,) = store.attempts_for(row.job_id)
    assert attempt["started_at"] and attempt["finished_at"] is None  # journaled, not yet sent
    assert attempt["run_id"] == "r1"
    assert attempt["attempt_token"] == claim.token


def test_second_claim_loses(store):
    row, _ = store.insert_job(ORDER)
    assert store.claim_and_record_intent(row.job_id) is not None
    assert store.claim_and_record_intent(row.job_id) is None


def test_concurrent_claims_have_exactly_one_winner(store):
    row, _ = store.insert_job(ORDER)
    results = []
    barrier = threading.Barrier(8)

    def contender():
        local = Store(store.path)  # separate connection per thread, like real workers
        barrier.wait()
        results.append(local.claim_and_record_intent(row.job_id))

    threads = [threading.Thread(target=contender) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    winners = [r for r in results if r is not None]
    assert len(winners) == 1


def test_stale_claim_cannot_record_after_sweep_and_reclaim(store):
    """Fencing: a worker whose claim was swept and reclaimed must not be able
    to write over the new owner's attempt."""
    row, _ = store.insert_job(ORDER)
    old_claim = store.claim_and_record_intent(row.job_id)
    store.sweep_stale_in_flight()                      # old claim orphaned; job UNKNOWN
    store.transition(row.job_id, JobState.UNKNOWN, JobState.RETRY_WAIT)
    new_claim = store.claim_and_record_intent(row.job_id)  # a new owner takes over
    assert new_claim.token != old_claim.token

    with pytest.raises(StaleClaimError):
        store.finish_attempt(
            row.job_id, old_claim, new_state=JobState.SUCCEEDED, outcome="stale write"
        )
    # The new owner's claim is untouched and still usable.
    store.finish_attempt(row.job_id, new_claim, new_state=JobState.SUCCEEDED, outcome="ok")
    assert store.get_job(row.job_id).state == JobState.SUCCEEDED


def test_finish_attempt_refuses_illegal_transition(store):
    row, _ = store.insert_job(ORDER)
    claim = store.claim_and_record_intent(row.job_id)
    store.finish_attempt(row.job_id, claim, new_state=JobState.SUCCEEDED, outcome="ok")
    with pytest.raises((IllegalTransition, StaleClaimError)):
        store.finish_attempt(row.job_id, claim, new_state=JobState.RETRY_WAIT, outcome="nope")


def test_429_does_not_consume_attempt_budget(store):
    row, _ = store.insert_job(ORDER)
    claim = store.claim_and_record_intent(row.job_id)
    store.finish_attempt(
        row.job_id, claim, new_state=JobState.RETRY_WAIT, outcome="rate_limited",
        http_status=429, counts_toward_budget=False,
    )
    assert store.get_job(row.job_id).attempts == 0


def test_sweep_charges_the_crashed_attempt_to_the_budget(store):
    """A crash-before-outcome attempt may have reached the server; a budget
    that forgets crashed attempts is not a budget."""
    row, _ = store.insert_job(ORDER)
    store.claim_and_record_intent(row.job_id)
    swept = store.sweep_stale_in_flight(run_id="r2")
    assert [j.job_id for j in swept] == [row.job_id]
    job = store.get_job(row.job_id)
    assert job.state == JobState.UNKNOWN  # a request may have gone out
    assert job.attempts == 1              # and it counts
    kinds = [(t["kind"], t["outcome"]) for t in store.attempts_for(row.job_id)]
    assert ("submit", "orphaned_by_crash") in kinds
    assert ("sweep", "swept_stale_in_flight") in kinds


def test_attempts_table_is_the_audit_trail(store):
    row, _ = store.insert_job(ORDER)
    claim = store.claim_and_record_intent(row.job_id)
    store.finish_attempt(row.job_id, claim, new_state=JobState.UNKNOWN, outcome="read_timeout")
    store.record_probe(row.job_id, outcome="reconcile_found", http_status=200)
    trail = store.attempts_for(row.job_id)
    assert [(t["kind"], t["outcome"]) for t in trail] == [
        ("submit", "read_timeout"),
        ("reconcile", "reconcile_found"),
    ]


def test_meta_roundtrip(store):
    assert store.get_meta("server_instance") is None
    store.set_meta("server_instance", "abc")
    store.set_meta("server_instance", "def")
    assert store.get_meta("server_instance") == "def"


def test_runs_are_recorded(store):
    store.record_run_start("r9", "submit", {"rps": 5})
    store.record_run_finish("r9")
    row = store._conn().execute("SELECT * FROM runs WHERE run_id='r9'").fetchone()
    assert row["command"] == "submit" and row["finished_at"] is not None
