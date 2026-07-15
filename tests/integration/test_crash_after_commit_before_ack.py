"""The interviewer's crash-window question, as executable proof.

Window A ("after commit, before ack"): the server processed the job and the
response arrived, but the process died before recording success locally.
Window B ("after intent, before send"): the process died after journaling the
attempt but (possibly) before the request left.

In both cases: kill the process for real, run `resume`, and assert against the
server's ledger that every key executed EXACTLY once."""

import json

from tests.conftest import FAST_ARGS, order, run_cli, write_jobs

JOB = order(0)


def _crash_submit(tmp_path, base_url, crash_point):
    db = str(tmp_path / "state.db")
    jobs = write_jobs(tmp_path / "jobs.jsonl", [JOB])
    proc = run_cli(
        ["submit", "--file", jobs, *FAST_ARGS],
        db=db, base_url=base_url,
        env={"AUTOMATION_CLI_CRASH_AFTER": crash_point},
    )
    assert proc.returncode == 137  # os._exit(137): no cleanup, no goodbye
    return db


def _resume(db, base_url):
    proc = run_cli(["resume", *FAST_ARGS], db=db, base_url=base_url)
    return proc, json.loads(proc.stdout)


def test_crash_after_server_processed_before_local_commit(tmp_path, service):
    server, base_url = service
    db = _crash_submit(tmp_path, base_url, "after-send-before-record")

    # The wreckage: intent journaled, job stuck IN_FLIGHT, server DID execute.
    status = json.loads(run_cli(["status"], db=db, base_url=base_url).stdout)
    assert status["summary"]["state_IN_FLIGHT"] == 1
    assert sum(e["process_count"] for e in server.ledger.values()) == 1

    proc, out = _resume(db, base_url)
    assert proc.returncode == 0, proc.stderr
    assert out["summary"]["stale_in_flight_swept"] == 1
    assert out["summary"]["reconciled_found"] == 1     # resolved by GET, not by re-POST
    assert out["jobs"][0]["state"] == "SUCCEEDED"
    # The invariant the whole design exists for:
    assert sum(e["process_count"] for e in server.ledger.values()) == 1


def test_crash_after_intent_before_send(tmp_path, service):
    server, base_url = service
    db = _crash_submit(tmp_path, base_url, "after-intent")

    assert len(server.ledger) == 0  # request never left

    proc, out = _resume(db, base_url)
    assert proc.returncode == 0, proc.stderr
    assert out["summary"]["stale_in_flight_swept"] == 1
    assert out["summary"]["reconciled_not_found"] == 1  # server: never saw it -> safe resend
    assert out["jobs"][0]["state"] == "SUCCEEDED"
    assert sum(e["process_count"] for e in server.ledger.values()) == 1


def test_crashed_run_resumes_with_the_same_idempotency_key(tmp_path, service):
    """Resume must reuse the key minted before the crash — a fresh key would
    turn the replay protection off exactly when it matters."""
    server, base_url = service
    db = _crash_submit(tmp_path, base_url, "after-send-before-record")
    key_before = json.loads(run_cli(["status"], db=db, base_url=base_url).stdout)["jobs"][0][
        "idempotency_key"
    ]
    _resume(db, base_url)
    key_after = json.loads(run_cli(["status"], db=db, base_url=base_url).stdout)["jobs"][0][
        "idempotency_key"
    ]
    assert key_before == key_after
    assert list(server.ledger.keys()) == [key_before]
