"""First-impression ergonomics a client will hit: --version, global flags in
either position, and config mistakes that must fail cleanly (exit 2) rather
than as a raw internal error, without leaving stray state behind."""

import json
import subprocess
import sys

from tests.conftest import order, write_jobs

CLI = [sys.executable, "-m", "automation_cli.cli"]


def _run(args, **kw):
    return subprocess.run(CLI + args, capture_output=True, text=True, timeout=30, **kw)


def test_version_flag_prints_a_version():
    proc = _run(["--version"])
    assert proc.returncode == 0
    assert proc.stdout.strip() == "automation-cli 0.1.0"


def test_json_flag_works_before_and_after_the_subcommand(tmp_path):
    """status is offline (no service needed); both flag positions must yield
    the same valid JSON on stdout."""
    db = str(tmp_path / "s.db")
    before = _run(["--db", db, "--json", "status"])
    after = _run(["--db", db, "status", "--json"])
    assert before.returncode == 0 and after.returncode == 0
    assert json.loads(before.stdout) == json.loads(after.stdout)  # identical, both valid JSON


def test_db_pointing_at_a_directory_is_a_config_error(tmp_path):
    proc = _run(["--db", str(tmp_path), "status"])  # tmp_path is a directory
    assert proc.returncode == 2  # config error, not a raw internal error
    assert "is a directory" in proc.stderr


def test_missing_jobs_file_is_a_config_error_and_creates_no_state(tmp_path):
    db = tmp_path / "state.db"
    proc = _run(["--db", str(db), "--base-url", "http://127.0.0.1:9",
                 "submit", "--file", str(tmp_path / "nope.jsonl")])
    assert proc.returncode == 2  # rejected before any side effect
    assert "no such file" in proc.stderr
    assert not db.exists()  # no stray state DB left behind


def test_directory_jobs_file_is_a_config_error(tmp_path):
    db = tmp_path / "state.db"
    proc = _run(["--db", str(db), "--base-url", "http://127.0.0.1:9",
                 "submit", "--file", str(tmp_path)])
    assert proc.returncode == 2
    assert not db.exists()


def test_help_renders_for_every_subcommand():
    top = _run(["--help"])
    assert top.returncode == 0 and "exit codes" in top.stdout
    for cmd in ("submit", "status", "resume", "reconcile", "export", "verify"):
        proc = _run([cmd, "--help"])
        assert proc.returncode == 0, f"{cmd} --help failed"
        assert cmd in proc.stdout


def test_valid_file_still_reaches_preflight(tmp_path, service):
    """A good --file is not rejected by the new guard; it runs normally."""
    from tests.conftest import FAST_ARGS, run_cli
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1)])
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert proc.returncode == 0, proc.stderr
