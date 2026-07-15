"""Regression tests for defects found in adversarial review — each test names
the failure it pins down."""

import json
import subprocess
import sys
import threading
import time

import httpx
import pytest

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs

JOB = order(0)


# -- exit 5: not done is not success ------------------------------------------------


def test_jobs_stuck_from_a_crashed_run_yield_incomplete_not_success(tmp_path, service):
    """A crashed run leaves a job IN_FLIGHT. A second plain `submit` of the same
    file cannot claim it — and must NOT exit 0 pretending everything succeeded."""
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [JOB])

    crashed = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url,
        env={"AUTOMATION_CLI_CRASH_AFTER": "after-intent"},
    )
    assert crashed.returncode == 137

    second = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert second.returncode == 5  # INCOMPLETE: the job is stuck, not succeeded
    summary = json.loads(second.stdout)["summary"]
    assert summary.get("state_IN_FLIGHT") == 1

    resume = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
    assert resume.returncode == 0  # and resume actually completes it


# -- run lock: resume must not hijack a live run -------------------------------------


def test_resume_refuses_to_run_while_a_submit_is_live(tmp_path, service_factory):
    server, base_url = service_factory(latency_ms=400)
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl",
        [order(i, symbol=f"L{i}") for i in range(6)],
    )
    live = subprocess.Popen(
        [sys.executable, "-m", "automation_cli.cli",
         "--db", db, "--base-url", base_url, "--json",
         "submit", "--file", jobs, *FAST_ARGS, "--rps", "4"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        time.sleep(0.6)  # the submit is mid-batch and holds the shared lock
        blocked = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
        assert blocked.returncode == 1
        assert "another run is active" in blocked.stderr
    finally:
        live.communicate(timeout=120)
    assert live.returncode == 0
    assert all(e["process_count"] == 1 for e in server.ledger.values())


# -- 429s must not burn the elapsed budget --------------------------------------------


def test_a_job_fed_only_429s_is_never_failed_permanent(tmp_path, service_factory):
    """Rate limiting is flow control: two 1s Retry-After pauses against a 1.5s
    elapsed budget must still end in success, not budget exhaustion."""
    server, base_url = service_factory(retry_after=1.0)
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl", [order(3, _chaos="429,429,none")]
    )
    proc = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS, "--max-elapsed", "1.5"],
        db=db, base_url=base_url,
    )
    assert proc.returncode == 0, proc.stderr
    (job,) = json.loads(proc.stdout)["jobs"]
    assert job["state"] == "SUCCEEDED"
    assert job["attempts"] == 1  # the two 429s consumed neither budget


# -- tuning validation is a usage error, not an internal one ---------------------------


@pytest.mark.parametrize(
    "flags",
    [
        ["--rps", "0"],
        ["--max-attempts", "0"],
        ["--concurrency", "0"],
        ["--backoff-base", "2", "--backoff-cap", "1"],
        ["--read-timeout", "-1"],
    ],
)
def test_invalid_tuning_exits_2_before_any_side_effect(tmp_path, service, flags):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [JOB])
    proc = run_cli(["submit", "--file", jobs, *flags], db=db, base_url=base_url)
    assert proc.returncode == 2
    assert not (tmp_path / "s.db").exists()  # rejected before any DB write


# -- stdout contract for verify --------------------------------------------------------


def test_verify_stdout_is_pure_json_when_piped(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [JOB])
    assert run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url).returncode == 0
    proc = run_cli(["verify"], db=db, base_url=base_url)
    parsed = json.loads(proc.stdout)  # the whole of stdout must parse
    assert parsed["summary"]["verdict"] == "CONSISTENT"
    assert "PROOF" in parsed["summary"]["proof"]  # the human line lives inside the JSON


# -- simulator ledger is TOCTOU-proof ---------------------------------------------------


def test_concurrent_same_key_posts_execute_exactly_once(service):
    server, base_url = service
    key = "same-key-everywhere"
    results = []

    def post():
        try:
            r = httpx.post(
                f"{base_url}/jobs", json={"symbol": "X", "side": "buy", "qty": 1},
                headers={"Idempotency-Key": key}, timeout=5.0,
            )
            results.append(r.status_code)
        except httpx.HTTPError:
            results.append(None)

    threads = [threading.Thread(target=post) for _ in range(10)]
    barrier_start = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert time.monotonic() - barrier_start < 10
    assert server.ledger[key]["process_count"] == 1  # ten racing POSTs, one execution


# -- input hygiene -----------------------------------------------------------------------


def test_utf8_bom_file_is_accepted(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    path = tmp_path / "bom.jsonl"
    path.write_bytes(b"\xef\xbb\xbf" + json.dumps(JOB).encode() + b"\n")
    proc = run_cli(["submit", "--file", str(path), *FAST_ARGS], db=db, base_url=base_url)
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["summary"]["rejected"] == 0
