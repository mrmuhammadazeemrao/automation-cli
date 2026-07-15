"""The interviewer's race question: two workers pull the same work at the same
time — what stops both from executing it?

Answer, in order of defense: the CAS claim (rowcount tells the loser), the
UNIQUE constraints in SQLite, and the server-side idempotency ledger. This
test runs two REAL processes against the same state DB and the same jobs file,
with server latency to force overlap, and asserts on the server's ledger.

Crucially it also asserts ZERO idempotent replays: the server's ledger never
had to save us, because the client CAS prevented duplicate POSTs in the first
place. Without that assertion, a broken client could hide behind an idempotent
server."""

import json
import subprocess
import sys

import httpx

from tests.conftest import FAST_ARGS, order, write_jobs


def test_two_processes_same_file_one_execution_per_key(tmp_path, service_factory):
    server, base_url = service_factory(latency_ms=80)
    db = str(tmp_path / "state.db")
    jobs = write_jobs(
        tmp_path / "jobs.jsonl",
        [order(i, symbol=f"RACE{i}") for i in range(8)],
    )

    def spawn():
        return subprocess.Popen(
            [sys.executable, "-m", "automation_cli.cli",
             "--db", db, "--base-url", base_url, "--json",
             "submit", "--file", jobs, *FAST_ARGS],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    a, b = spawn(), spawn()
    out_a, err_a = a.communicate(timeout=120)
    out_b, err_b = b.communicate(timeout=120)

    # 0 = it saw every job finish; 5 (INCOMPLETE) = honest "the other process
    # still held some jobs when I exited". Both are correct; success claimed
    # for unfinished work would not be.
    assert a.returncode in (0, 5), err_a
    assert b.returncode in (0, 5), err_b

    # Ground truth: 8 keys, 8 executions, zero duplicates — no matter how the
    # two processes interleaved.
    assert len(server.ledger) == 8
    assert all(e["process_count"] == 1 for e in server.ledger.values())

    # The strong claim: the CLIENT prevented duplicate sends. The server's
    # replay shield was never needed.
    stats = httpx.get(f"{base_url}/admin/stats").json()
    assert stats["replays"] == 0

    # Once both processes have exited, the batch IS done and both reported
    # every job as either finished or held by the other (never lost).
    for out in (out_a, out_b):
        summary = json.loads(out)["summary"]
        assert summary.get("state_SUCCEEDED", 0) + summary.get("state_IN_FLIGHT", 0) == 8
