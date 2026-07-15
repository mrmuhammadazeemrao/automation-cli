"""The export subcommand produces a dead-letter feed of failed jobs as JSONL."""

import json

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_export_produces_a_dead_letter_feed(tmp_path, service):
    _, base_url = service
    db = str(tmp_path / "s.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [order(1, _chaos="fail"), order(2)])
    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert proc.returncode == 3

    exported = run_cli(["export"], db=db, base_url=base_url)
    assert exported.returncode == 0
    lines = [json.loads(line) for line in exported.stdout.strip().splitlines()]
    assert len(lines) == 1
    assert lines[0]["state"] == "FAILED_PERMANENT"
    assert lines[0]["payload"]["symbol"] == "AAPL"
    assert "client_order_id" in lines[0]
