"""One test per service behavior named in the brief, forced deterministically
via scripted `_chaos` plans, asserted against BOTH the client's state and the
server's ground-truth ledger."""

import json

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def _submit(tmp_path, base_url, payloads, extra_args=()):
    db = str(tmp_path / "state.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", payloads)
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS, *extra_args], db=db, base_url=base_url)
    return db, proc, json.loads(proc.stdout) if proc.stdout.strip() else {}


def test_http_500_retried_until_success(tmp_path, service):
    server, base_url = service
    _, proc, out = _submit(tmp_path, base_url, [order(_chaos="500,500,none")])
    assert proc.returncode == 0, proc.stderr
    (job,) = out["jobs"]
    assert job["state"] == "SUCCEEDED"
    assert job["attempts"] == 3  # two 500s consumed budget, third attempt landed
    (entry,) = server.ledger.values()
    assert entry["process_count"] == 1


def test_http_500_forever_exhausts_budget_to_failed_permanent(tmp_path, service):
    server, base_url = service
    db, proc, out = _submit(
        tmp_path, base_url, [order(_chaos="500")], extra_args=["--max-attempts", "3"],
    )
    assert proc.returncode == 3
    (job,) = out["jobs"]
    assert job["state"] == "FAILED_PERMANENT"
    assert "budget exhausted" in job["last_error"]
    assert len(server.ledger) == 0  # 500s never process; nothing executed
    # And we did not guess: the timeline shows the final probe agreeing (404).
    status = json.loads(run_cli(["status", job["client_order_id"]], db=db,
                                base_url=base_url).stdout)
    assert any(t["outcome"] == "final_probe_not_found" for t in status["timeline"])


def test_read_timeout_is_processed_without_response(tmp_path, service):
    """THE flagship scenario: the server did the work, we never saw the reply.
    A naive client re-POSTs and double-executes; this one goes UNKNOWN,
    reconciles by key, and adopts the result. Exactly one execution."""
    server, base_url = service
    db, proc, out = _submit(tmp_path, base_url, [order(_chaos="timeout")])
    assert proc.returncode == 0, proc.stderr
    (job,) = out["jobs"]
    assert job["state"] == "SUCCEEDED"
    (entry,) = server.ledger.values()
    assert entry["process_count"] == 1  # reconciliation adopted; never re-executed

    status = json.loads(
        run_cli(["status", job["client_order_id"]], db=db, base_url=base_url).stdout
    )
    outcomes = [t["outcome"] for t in status["timeline"]]
    assert any(o.startswith("read_timeout") for o in outcomes)
    assert "reconcile_success" in outcomes  # resolved by a GET, not a blind re-POST


def test_processed_then_dropped_connection(tmp_path, service):
    server, base_url = service
    _, proc, out = _submit(tmp_path, base_url, [order(_chaos="drop")])
    assert proc.returncode == 0, proc.stderr
    assert out["jobs"][0]["state"] == "SUCCEEDED"
    (entry,) = server.ledger.values()
    assert entry["process_count"] == 1


def test_mid_body_disconnect_not_trusted_as_success(tmp_path, service):
    """A 200 status line with a truncated body must not count as confirmation."""
    server, base_url = service
    db, proc, out = _submit(tmp_path, base_url, [order(_chaos="cut")])
    assert proc.returncode == 0, proc.stderr
    (job,) = out["jobs"]
    assert job["state"] == "SUCCEEDED"
    (entry,) = server.ledger.values()
    assert entry["process_count"] == 1
    status = json.loads(
        run_cli(["status", job["client_order_id"]], db=db, base_url=base_url).stdout
    )
    assert any(
        t["outcome"] and ("disconnect" in t["outcome"] or "read_error" in t["outcome"]
                          or "bad_body" in t["outcome"])
        for t in status["timeline"]
    )


def test_accepted_pending_is_polled_not_celebrated(tmp_path, service):
    """A 202 with status 'queued' is not success. The client parks the job,
    polls by key, and only adopts a terminal 'completed'."""
    server, base_url = service
    db, proc, out = _submit(tmp_path, base_url, [order(_chaos="pending")])
    assert proc.returncode == 0, proc.stderr
    (job,) = out["jobs"]
    assert job["state"] == "SUCCEEDED"
    (entry,) = server.ledger.values()
    assert entry["process_count"] == 1
    status = json.loads(
        run_cli(["status", job["client_order_id"]], db=db, base_url=base_url).stdout
    )
    outcomes = [t["outcome"] for t in status["timeline"]]
    assert any("status_queued" in (o or "") for o in outcomes)   # 202 recorded as pending
    assert "reconcile_success" in outcomes                        # then resolved by polling


def test_server_side_business_failure_is_permanent_not_success(tmp_path, service):
    """200 + {"status": "failed"} means the ORDER failed. Treating any 2xx as
    success would mark a rejected order as filled."""
    server, base_url = service
    _, proc, out = _submit(tmp_path, base_url, [order(_chaos="fail")])
    assert proc.returncode == 3
    (job,) = out["jobs"]
    assert job["state"] == "FAILED_PERMANENT"
    assert "status_failed" in job["last_error"]
    (entry,) = server.ledger.values()
    assert entry["process_count"] == 0  # a rejection is a decision, not an execution


def test_429_honors_retry_after_and_costs_no_budget(tmp_path, service):
    server, base_url = service
    db, proc, out = _submit(tmp_path, base_url, [order(_chaos="429,none")])
    assert proc.returncode == 0, proc.stderr
    (job,) = out["jobs"]
    assert job["state"] == "SUCCEEDED"
    assert job["attempts"] == 1  # the 429 attempt did not count toward the budget
    status = json.loads(
        run_cli(["status", job["client_order_id"]], db=db, base_url=base_url).stdout
    )
    submits = [t for t in status["timeline"] if t["kind"] == "submit"]
    assert [t["http_status"] for t in submits] == [429, 200]


def test_permanent_400_fails_fast_without_retry(tmp_path, service):
    server, base_url = service
    _, proc, out = _submit(tmp_path, base_url, [order(_chaos="400")])
    assert proc.returncode == 3
    (job,) = out["jobs"]
    assert job["state"] == "FAILED_PERMANENT"
    assert job["attempts"] == 1  # retrying a rejection cannot change the answer
    assert len(server.ledger) == 0


def test_duplicate_service_job_ids_never_confuse_identity(tmp_path, service):
    """The service hands out colliding service_job_ids by design; jobs must be
    tracked by the client's own idempotency key regardless."""
    server, base_url = service
    payloads = [order(i, symbol=f"S{i}") for i in range(25)]
    _, proc, out = _submit(tmp_path, base_url, payloads)
    assert proc.returncode == 0, proc.stderr
    assert all(j["state"] == "SUCCEEDED" for j in out["jobs"])
    service_ids = [j["service_job_id"] for j in out["jobs"]]
    assert len(set(service_ids)) < len(service_ids)  # collisions actually occurred
    assert len(server.ledger) == 25  # ...yet every job executed exactly once
    assert all(e["process_count"] == 1 for e in server.ledger.values())
