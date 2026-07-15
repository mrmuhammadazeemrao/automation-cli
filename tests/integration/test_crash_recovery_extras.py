"""Crash-recovery edges that support claim fencing: the first run on a fresh
machine must create its own state directory, and an incompatible older state
file must fail with a clear message rather than a raw error."""

import sqlite3

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_first_run_creates_the_state_directory(tmp_path, service):
    """The default DB lives under a per-user state dir; the very first submit
    on a fresh machine must create it, not die on the lock file."""
    _, base_url = service
    fresh = tmp_path / "does" / "not" / "exist" / "yet" / "s.db"
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=str(fresh), base_url=base_url)
    assert proc.returncode == 0, proc.stderr
    assert fresh.exists()


def test_incompatible_state_file_fails_with_a_clear_message(tmp_path, service):
    _, base_url = service
    db = tmp_path / "old.db"
    conn = sqlite3.connect(db)  # a legacy schema: jobs without client_order_id
    conn.execute("CREATE TABLE jobs (job_id TEXT PRIMARY KEY, payload_hash TEXT)")
    conn.commit()
    conn.close()
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=str(db), base_url=base_url)
    assert proc.returncode == 1
    assert "incompatible older version" in proc.stderr
