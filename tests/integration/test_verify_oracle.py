"""verify is a real oracle, not a rubber stamp: unfinished local work, server
executions the client does not own, and payload-fingerprint mismatches all fail
the audit. Reconciliation that only produces re-drivable work is INCOMPLETE."""

import json

import httpx

from automation_cli.store import Store
from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_verify_with_unfinished_jobs_is_not_consistent(tmp_path, service):
    """Reported repro: '1 jobs tracked, 0 succeeded, 0 executions - CONSISTENT'.
    Unfinished local work means there is nothing to attest: exit 5, not 0."""
    _, base_url = service
    db = str(tmp_path / "s.db")
    Store(db).insert_job(order(1))  # a PENDING job, nothing sent
    proc = run_cli(["verify"], db=db, base_url=base_url)
    assert proc.returncode == 5
    assert json.loads(proc.stdout)["summary"]["verdict"] == "UNRESOLVED"


def test_verify_flags_server_executions_the_client_does_not_own(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    assert run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url).returncode == 0
    # Someone (not this client) executed another key on the server.
    httpx.post(f"{base_url}/jobs", json={"x": 1}, headers={"Idempotency-Key": "foreign-key"})
    proc = run_cli(["verify"], db=db, base_url=base_url)
    assert proc.returncode == 1
    summary = json.loads(proc.stdout)["summary"]
    assert summary["verdict"] == "INCONSISTENT"
    assert any("foreign-key" in p for p in summary["problems"])


def test_verify_checks_payload_fingerprints(tmp_path, service):
    server, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    assert run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url).returncode == 0
    key = next(iter(server.ledger))
    server.ledger[key]["payload_hash"] = "tampered"  # server-side content mismatch
    proc = run_cli(["verify"], db=db, base_url=base_url)
    assert proc.returncode == 1
    assert any("fingerprint" in p for p in json.loads(proc.stdout)["summary"]["problems"])


def test_reconcile_reports_incomplete_when_work_remains(tmp_path, service_factory):
    _, base_url = service_factory()
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    crashed = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url,
        env={"AUTOMATION_CLI_CRASH_AFTER": "after-intent"},  # never reached the server
    )
    assert crashed.returncode == 137
    Store(db).sweep_stale_in_flight()  # what resume would do; reconcile alone must not sweep

    proc = run_cli(["reconcile"], db=db, base_url=base_url)
    assert proc.returncode == 5  # 404 -> RETRY_WAIT: resolved, but nothing is DONE
    assert json.loads(proc.stdout)["summary"]["not_found"] == 1
