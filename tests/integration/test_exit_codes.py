"""Exit codes are part of the interface: other automation scripts against them.
Each documented code is produced by a real scenario here, including the
precedence rule (UNKNOWN > FAILED_PERMANENT > OK)."""

import json
import signal
import subprocess
import sys
import time

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_usage_error_is_2(tmp_path, service):
    _, base_url = service
    proc = run_cli(["submit"], db=str(tmp_path / "s.db"), base_url=base_url)  # missing --file
    assert proc.returncode == 2


def test_service_down_preflight_is_1_and_jobs_stay_pending(tmp_path):
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    proc = run_cli(  # port 9 (discard): nothing is listening there
        ["submit", "--file", jobs, *FAST_ARGS], db=db, base_url="http://127.0.0.1:9"
    )
    assert proc.returncode == 1
    assert "unreachable" in proc.stderr
    status = json.loads(run_cli(["status"], db=db, base_url="http://127.0.0.1:9").stdout)
    assert status["summary"].get("state_PENDING") == 1  # fail fast, fail safe: nothing sent


def test_all_success_is_0(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    assert run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url).returncode == 0


def test_permanent_failure_is_3(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl", [order(1, _chaos="400")]
    )
    assert run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url).returncode == 3


def test_unknown_after_failed_reconcile_is_4(tmp_path, service_factory):
    # GET /jobs/{key} disabled: the job is processed, the response dropped, and
    # reconciliation impossible. The only honest answer is "I don't know" = 4.
    _, base_url = service_factory(disable_get=True)
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl", [order(1, _chaos="drop")]
    )
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert proc.returncode == 4
    status = json.loads(run_cli(["status"], db=db, base_url=base_url).stdout)
    assert status["summary"].get("state_UNKNOWN") == 1


def test_unknown_outranks_permanent_failure(tmp_path, service_factory):
    _, base_url = service_factory(disable_get=True)
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl",
        [
            order(1, _chaos="400"),   # -> exit 3 territory
            order(2, side="sell", _chaos="drop"),  # -> exit 4 territory
        ],
    )
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert proc.returncode == 4  # "don't know if money moved" outranks "known failure"


def test_rejected_lines_alone_mean_3_not_0(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl",
        [order(1), order(2, side="hold")],
    )
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert proc.returncode == 3  # one job succeeded, one can never execute — not a success


def test_sigint_is_130_and_resume_finishes_cleanly(tmp_path, service_factory):
    server, base_url = service_factory(latency_ms=300)
    db = str(tmp_path / "s.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl",
        [order(i, symbol=f"S{i}") for i in range(12)],
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "automation_cli.cli",
         "--db", db, "--base-url", base_url, "--json",
         "submit", "--file", jobs, *FAST_ARGS, "--rps", "5", "--concurrency", "2"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    time.sleep(1.0)  # mid-batch: 12 jobs at 5 rps cannot be done yet
    proc.send_signal(signal.SIGINT)
    proc.communicate(timeout=60)
    assert proc.returncode == 130

    resume = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
    assert resume.returncode == 0, resume.stderr
    assert all(e["process_count"] == 1 for e in server.ledger.values())
    status = json.loads(run_cli(["status"], db=db, base_url=base_url).stdout)
    assert status["summary"].get("state_SUCCEEDED") == 12
