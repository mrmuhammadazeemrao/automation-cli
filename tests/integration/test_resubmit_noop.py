"""'Prevent duplicate submissions' includes the operator's fat finger:
running the same file twice must be a reported no-op, not a re-execution."""

import json

import httpx

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs


def test_resubmitting_the_same_file_sends_nothing(tmp_path, service):
    server, base_url = service
    db = str(tmp_path / "s.db")
    payloads = [order(i, symbol=f"S{i}") for i in range(5)]
    jobs = write_jobs(tmp_path / "jobs.jsonl", payloads)

    first = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert first.returncode == 0, first.stderr
    posts_after_first = httpx.get(f"{base_url}/admin/stats").json()["requests"]

    second = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=db, base_url=base_url)
    assert second.returncode == 0, second.stderr
    summary = json.loads(second.stdout)["summary"]
    assert summary["newly_inserted"] == 0
    assert summary["deduplicated"] == 5
    assert summary["state_SUCCEEDED"] == 5

    posts_after_second = httpx.get(f"{base_url}/admin/stats").json()["requests"]
    assert posts_after_second == posts_after_first  # not a single POST left the client
    assert all(e["process_count"] == 1 for e in server.ledger.values())
