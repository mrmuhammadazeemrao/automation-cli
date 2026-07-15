"""Budget exhaustion probes the server before declaring failure: a 500 can
fire after the side effect, so a spent attempt budget must reconcile before
FAILED_PERMANENT."""

import json
import threading

import httpx

from automation_cli.client import ServiceClient, Timeouts
from automation_cli.ratelimit import PauseGate, TokenBucket
from automation_cli.retry import RetryPolicy
from automation_cli.state import JobState
from automation_cli.store import Store
from automation_cli.worker import run_jobs
from tests.conftest import order


def _exhausted_job(tmp_path, base_url):
    """A job whose one-attempt budget is spent on a 500."""
    db = str(tmp_path / "s.db")
    store = Store(db)
    row, _ = store.insert_job(order(9))
    claim = store.claim_and_record_intent(row.job_id)
    store.finish_attempt(
        row.job_id, claim, new_state=JobState.RETRY_WAIT, outcome="http_500", http_status=500,
    )
    assert store.get_job(row.job_id).attempts == 1
    client = ServiceClient(base_url, Timeouts(read=1.0))
    return store, client, row


def _drive(store, client, job_id):
    return run_jobs(
        store, client, [job_id],
        policy=RetryPolicy(max_attempts=1, max_elapsed=10, max_wall=20,
                           backoff_base=0.01, backoff_cap=0.05),
        bucket=TokenBucket(100), gate=PauseGate(),
        shutdown=threading.Event(), concurrency=1,
    )


def test_exhausted_job_that_actually_executed_is_recovered_not_failed(tmp_path, service):
    """A 500 can fire AFTER the side effect. When the budget runs out, the
    final probe finds the completed work and adopts it."""
    server, base_url = service
    store, client, row = _exhausted_job(tmp_path, base_url)
    # The 'processed then 500' history: the server actually has the work.
    httpx.post(
        f"{base_url}/jobs", json={k: v for k, v in json.loads(row.payload_json).items()},
        headers={"Idempotency-Key": row.idempotency_key},
    )
    _drive(store, client, row.job_id)
    assert store.get_job(row.job_id).state == JobState.SUCCEEDED
    assert sum(e["process_count"] for e in server.ledger.values()) == 1
    outcomes = [t["outcome"] for t in store.attempts_for(row.job_id)]
    assert "final_probe_success" in outcomes


def test_exhausted_job_the_server_never_saw_fails_with_evidence(tmp_path, service):
    server, base_url = service
    store, client, row = _exhausted_job(tmp_path, base_url)
    _drive(store, client, row.job_id)
    job = store.get_job(row.job_id)
    assert job.state == JobState.FAILED_PERMANENT
    assert "final probe: not_found" in job.last_error
