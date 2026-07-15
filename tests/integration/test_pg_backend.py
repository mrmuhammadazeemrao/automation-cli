"""The optional PostgreSQL backend, tested against a real throwaway postgres
(initdb into a temp dir; skipped when the binaries are not installed).

The invariants must be identical to SQLite's: business identity, CAS claims,
fencing, and the advisory run lock's liveness property."""

import json

import pytest

from automation_cli.pg_store import PgRunLock, PgStore
from automation_cli.runlock import RunLockHeld
from automation_cli.state import JobState
from automation_cli.store import StaleClaimError
from tests.conftest import FAST_ARGS, order, run_cli, write_jobs

pytestmark = pytest.mark.usefixtures("pg_dsn")


@pytest.fixture
def pg(pg_dsn):
    store = PgStore(pg_dsn)
    conn = store._conn()
    conn.execute("TRUNCATE attempts, jobs, runs, meta")
    yield store
    store.close()


def test_identity_dedupe_and_conflict(pg):
    payload = order(1)
    _, first = pg.insert_job(payload)
    _, second = pg.insert_job(dict(payload))
    _, third = pg.insert_job({**payload, "qty": 999})
    assert (first, second, third) == ("inserted", "duplicate", "conflict")


def test_claim_cas_and_fencing(pg):
    row, _ = pg.insert_job(order(2))
    claim = pg.claim_and_record_intent(row.job_id, run_id="r1")
    assert claim is not None
    assert pg.claim_and_record_intent(row.job_id) is None  # CAS: one winner

    pg.sweep_stale_in_flight()
    pg.transition(row.job_id, JobState.UNKNOWN, JobState.RETRY_WAIT)
    new_claim = pg.claim_and_record_intent(row.job_id)
    with pytest.raises(StaleClaimError):
        pg.finish_attempt(row.job_id, claim, new_state=JobState.SUCCEEDED, outcome="stale")
    pg.finish_attempt(row.job_id, new_claim, new_state=JobState.SUCCEEDED, outcome="ok")
    assert pg.get_job(row.job_id).state == JobState.SUCCEEDED


def test_sweep_charges_budget(pg):
    row, _ = pg.insert_job(order(3))
    pg.claim_and_record_intent(row.job_id)
    swept = pg.sweep_stale_in_flight()
    assert [j.job_id for j in swept] == [row.job_id]
    job = pg.get_job(row.job_id)
    assert job.state == JobState.UNKNOWN and job.attempts == 1


def test_advisory_run_lock_shared_vs_exclusive(pg_dsn):
    with PgRunLock(pg_dsn, exclusive=False):
        with PgRunLock(pg_dsn, exclusive=False):  # two submitters may coexist
            with pytest.raises(RunLockHeld):
                PgRunLock(pg_dsn, exclusive=True).__enter__()  # resume may not


def test_cli_end_to_end_against_postgres(pg_dsn, service, tmp_path):
    server, base_url = service
    scrub = PgStore(pg_dsn)
    scrub._conn().execute("TRUNCATE attempts, jobs, runs, meta")
    scrub.close()
    jobs = write_jobs(
        tmp_path / "jobs.jsonl",
        [order(i, symbol=f"PG{i}", _chaos="500,none" if i % 2 else None) for i in range(4)],
    )
    # strip the None chaos fields to keep payloads clean
    cleaned = []
    for line in open(jobs, encoding="utf-8"):
        payload = json.loads(line)
        if payload.get("_chaos") is None:
            payload.pop("_chaos", None)
        cleaned.append(payload)
    jobs = write_jobs(tmp_path / "jobs2.jsonl", cleaned)

    proc = run_cli(["submit", "--file", jobs, *FAST_ARGS], db=pg_dsn, base_url=base_url)
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)
    assert out["summary"]["state_SUCCEEDED"] == 4
    assert all(e["process_count"] == 1 for e in server.ledger.values())

    verify = run_cli(["verify"], db=pg_dsn, base_url=base_url)
    assert verify.returncode == 0, verify.stdout
