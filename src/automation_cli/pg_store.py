"""Optional PostgreSQL backend (install with: pip install "automation-cli[pg]").

Same contract as the SQLite Store, selected by passing a DSN as --db:

    automation-cli --db postgresql://user@host/dbname submit ...

What changes and what does not:

- Identity, fencing, and the write-ahead ordering are identical; the schema is
  a direct translation and the CAS claim adds FOR UPDATE SKIP LOCKED so a row
  locked by a concurrent claimer is skipped instead of waited on. This is the
  backend for multiple worker HOSTS sharing one state store.
- Run coordination uses session-scoped advisory locks instead of flock:
  submitters take the lock shared, resume takes it exclusive, and Postgres
  releases it when the session dies (kill -9 included), which preserves the
  "a held lock is proof of liveness" property the recovery design relies on.
"""

from __future__ import annotations

import json
import threading
import uuid

from .runlock import RunLockHeld
from .state import JobState, assert_transition
from .store import Claim, JobRow, StaleClaimError, canonical_payload, payload_hash, utcnow_iso

try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError as _e:  # pragma: no cover - exercised only without the extra
    psycopg = None
    _IMPORT_ERROR = _e

# One arbitrary-but-stable key for the advisory run lock, shared by every
# process that coordinates on the same database.
_ADVISORY_KEY = 0x41434C31  # "ACL1"

_PG_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
  run_id      TEXT PRIMARY KEY,
  command     TEXT NOT NULL,
  policy_json TEXT NOT NULL,
  started_at  TEXT NOT NULL,
  finished_at TEXT
);

CREATE TABLE IF NOT EXISTS jobs (
  job_id                TEXT PRIMARY KEY,
  client_order_id       TEXT NOT NULL UNIQUE,
  idempotency_key       TEXT NOT NULL UNIQUE,
  payload_json          TEXT NOT NULL,
  payload_hash          TEXT NOT NULL,
  state                 TEXT NOT NULL CHECK (state IN
    ('PENDING','IN_FLIGHT','RETRY_WAIT','UNKNOWN','SUCCEEDED','FAILED_PERMANENT')),
  attempts              INTEGER NOT NULL DEFAULT 0,
  next_attempt_at       TEXT,
  current_attempt_token TEXT,
  service_job_id        TEXT,
  last_error            TEXT,
  created_at            TEXT NOT NULL,
  updated_at            TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
  id            BIGSERIAL PRIMARY KEY,
  job_id        TEXT NOT NULL REFERENCES jobs(job_id),
  attempt_no    INTEGER NOT NULL,
  attempt_token TEXT,
  run_id        TEXT,
  kind          TEXT NOT NULL DEFAULT 'submit',
  started_at    TEXT NOT NULL,
  finished_at   TEXT,
  outcome       TEXT,
  http_status   INTEGER,
  response_json TEXT,
  UNIQUE(job_id, attempt_no)
);

CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);
"""


def _require_psycopg() -> None:
    if psycopg is None:
        raise RuntimeError(
            'the PostgreSQL backend needs psycopg: pip install "automation-cli[pg]"'
        ) from _IMPORT_ERROR


class PgRunLock:
    """Advisory-lock analog of runlock.RunLock, with identical semantics."""

    def __init__(self, dsn: str, *, exclusive: bool):
        _require_psycopg()
        self.dsn = dsn
        self.exclusive = exclusive
        self._conn = None

    def __enter__(self) -> PgRunLock:
        self._conn = psycopg.connect(self.dsn, autocommit=True)
        fn = "pg_try_advisory_lock" if self.exclusive else "pg_try_advisory_lock_shared"
        got = self._conn.execute(f"SELECT {fn}(%s)", (_ADVISORY_KEY,)).fetchone()[0]
        if not got:
            self._conn.close()
            self._conn = None
            raise RunLockHeld(self.dsn, self.exclusive)
        return self

    def __exit__(self, *exc) -> None:
        if self._conn is not None:
            self._conn.close()  # session end releases the advisory lock
            self._conn = None


class PgStore:
    """PostgreSQL twin of store.Store; one connection per thread."""

    def __init__(self, dsn: str):
        _require_psycopg()
        self.path = dsn
        self._local = threading.local()
        with self._conn().transaction():
            self._conn().execute(_PG_SCHEMA)

    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None or conn.closed:
            conn = psycopg.connect(self.path, row_factory=dict_row, autocommit=True)
            self._local.conn = conn
        return conn

    # -- ingestion ------------------------------------------------------------

    def insert_job(self, payload: dict) -> tuple[JobRow, str]:
        conn = self._conn()
        now = utcnow_iso()
        order_id = payload["client_order_id"]
        phash = payload_hash(payload)
        cur = conn.execute(
            """INSERT INTO jobs
                 (job_id, client_order_id, idempotency_key, payload_json, payload_hash,
                  state, created_at, updated_at)
               VALUES (%s, %s, %s, %s, %s, 'PENDING', %s, %s)
               ON CONFLICT (client_order_id) DO NOTHING""",
            (str(uuid.uuid4()), order_id, str(uuid.uuid4()),
             canonical_payload(payload), phash, now, now),
        )
        inserted = cur.rowcount == 1
        row = conn.execute(
            "SELECT * FROM jobs WHERE client_order_id = %s", (order_id,)
        ).fetchone()
        job = JobRow.from_row(row)
        if inserted:
            return job, "inserted"
        if row["payload_hash"] != phash:
            return job, "conflict"
        return job, "duplicate"

    # -- claiming ----------------------------------------------------------------

    def claim_and_record_intent(self, job_id: str, run_id: str | None = None) -> Claim | None:
        conn = self._conn()
        now = utcnow_iso()
        token = str(uuid.uuid4())
        with conn.transaction():
            # SKIP LOCKED: a row a concurrent claimer holds is someone else's
            # job right now — skip instead of queueing behind them.
            row = conn.execute(
                """SELECT job_id FROM jobs
                   WHERE job_id = %s AND state IN ('PENDING', 'RETRY_WAIT')
                   FOR UPDATE SKIP LOCKED""",
                (job_id,),
            ).fetchone()
            if row is None:
                return None
            conn.execute(
                """UPDATE jobs SET state = 'IN_FLIGHT', current_attempt_token = %s,
                                   updated_at = %s
                   WHERE job_id = %s""",
                (token, now, job_id),
            )
            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS n FROM attempts WHERE job_id = %s",
                (job_id,),
            ).fetchone()["n"]
            conn.execute(
                """INSERT INTO attempts
                     (job_id, attempt_no, attempt_token, run_id, kind, started_at)
                   VALUES (%s, %s, %s, %s, 'submit', %s)""",
                (job_id, attempt_no, token, run_id, now),
            )
        return Claim(attempt_no=attempt_no, token=token)

    # -- recording outcomes ---------------------------------------------------------

    def finish_attempt(
        self,
        job_id: str,
        claim: Claim,
        *,
        new_state: JobState,
        outcome: str,
        http_status: int | None = None,
        response_json: str | None = None,
        next_attempt_at: str | None = None,
        service_job_id: str | None = None,
        last_error: str | None = None,
        counts_toward_budget: bool = True,
    ) -> None:
        job = self.get_job(job_id)
        assert_transition(job.state, new_state)
        conn = self._conn()
        now = utcnow_iso()
        try:
            with conn.transaction():
                cur = conn.execute(
                    """UPDATE attempts
                       SET finished_at = %s, outcome = %s, http_status = %s, response_json = %s
                       WHERE job_id = %s AND attempt_no = %s AND attempt_token = %s
                         AND finished_at IS NULL""",
                    (now, outcome, http_status, response_json,
                     job_id, claim.attempt_no, claim.token),
                )
                if cur.rowcount != 1:
                    raise StaleClaimError(
                        f"attempt {claim.attempt_no} of job {job_id} is not ours"
                    )
                cur = conn.execute(
                    """UPDATE jobs SET state = %s, attempts = attempts + %s,
                                       next_attempt_at = %s, current_attempt_token = NULL,
                                       service_job_id = COALESCE(%s, service_job_id),
                                       last_error = %s, updated_at = %s
                       WHERE job_id = %s AND state = %s AND current_attempt_token = %s""",
                    (new_state.value, 1 if counts_toward_budget else 0, next_attempt_at,
                     service_job_id, last_error, now, job_id, job.state.value, claim.token),
                )
                if cur.rowcount != 1:
                    raise StaleClaimError(f"job {job_id} was reclaimed; refusing to record")
        except StaleClaimError:
            raise

    def transition(
        self,
        job_id: str,
        src: JobState,
        dst: JobState,
        *,
        next_attempt_at: str | None = None,
        last_error: str | None = None,
        service_job_id: str | None = None,
    ) -> bool:
        assert_transition(src, dst)
        cur = self._conn().execute(
            """UPDATE jobs SET state = %s, next_attempt_at = %s, last_error = %s,
                               current_attempt_token = NULL,
                               service_job_id = COALESCE(%s, service_job_id), updated_at = %s
               WHERE job_id = %s AND state = %s""",
            (dst.value, next_attempt_at, last_error, service_job_id,
             utcnow_iso(), job_id, src.value),
        )
        return cur.rowcount == 1

    def record_probe(
        self,
        job_id: str,
        *,
        outcome: str,
        kind: str = "reconcile",
        http_status: int | None = None,
        response_json: str | None = None,
        run_id: str | None = None,
    ) -> None:
        conn = self._conn()
        now = utcnow_iso()
        with conn.transaction():
            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS n FROM attempts WHERE job_id = %s",
                (job_id,),
            ).fetchone()["n"]
            conn.execute(
                """INSERT INTO attempts
                     (job_id, attempt_no, run_id, kind, started_at, finished_at,
                      outcome, http_status, response_json)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (job_id, attempt_no, run_id, kind, now, now, outcome, http_status, response_json),
            )

    # -- runs & meta ------------------------------------------------------------------

    def record_run_start(self, run_id: str, command: str, policy: dict) -> None:
        self._conn().execute(
            """INSERT INTO runs (run_id, command, policy_json, started_at)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (run_id) DO UPDATE SET started_at = EXCLUDED.started_at""",
            (run_id, command, json.dumps(policy, default=str), utcnow_iso()),
        )

    def record_run_finish(self, run_id: str) -> None:
        self._conn().execute(
            "UPDATE runs SET finished_at = %s WHERE run_id = %s", (utcnow_iso(), run_id)
        )

    def get_meta(self, key: str) -> str | None:
        row = self._conn().execute("SELECT value FROM meta WHERE key = %s", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        self._conn().execute(
            """INSERT INTO meta (key, value) VALUES (%s, %s)
               ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""",
            (key, value),
        )

    # -- queries -------------------------------------------------------------------------

    def get_job(self, job_id: str) -> JobRow:
        row = self._conn().execute(
            "SELECT * FROM jobs WHERE job_id = %s", (job_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"no such job: {job_id}")
        return JobRow.from_row(row)

    def find_job(self, ref: str) -> JobRow | None:
        row = self._conn().execute(
            """SELECT * FROM jobs
               WHERE client_order_id = %s OR idempotency_key = %s OR job_id = %s""",
            (ref, ref, ref),
        ).fetchone()
        return JobRow.from_row(row) if row else None

    def jobs_in_states(self, states: list[JobState]) -> list[JobRow]:
        rows = self._conn().execute(
            "SELECT * FROM jobs WHERE state = ANY(%s) ORDER BY created_at",
            ([s.value for s in states],),
        ).fetchall()
        return [JobRow.from_row(r) for r in rows]

    def all_jobs(self) -> list[JobRow]:
        rows = self._conn().execute("SELECT * FROM jobs ORDER BY created_at").fetchall()
        return [JobRow.from_row(r) for r in rows]

    def states_for(self, job_ids: list[str]) -> list[str]:
        if not job_ids:
            return []
        rows = self._conn().execute(
            "SELECT state FROM jobs WHERE job_id = ANY(%s)", (job_ids,)
        ).fetchall()
        return [r["state"] for r in rows]

    def counts_by_state(self) -> dict[str, int]:
        rows = self._conn().execute(
            "SELECT state, COUNT(*) AS n FROM jobs GROUP BY state"
        ).fetchall()
        return {r["state"]: r["n"] for r in rows}

    def attempts_for(self, job_id: str) -> list[dict]:
        rows = self._conn().execute(
            "SELECT * FROM attempts WHERE job_id = %s ORDER BY attempt_no", (job_id,)
        ).fetchall()
        return [dict(r) for r in rows]

    def sweep_stale_in_flight(self, run_id: str | None = None) -> list[JobRow]:
        conn = self._conn()
        swept = []
        for job in self.jobs_in_states([JobState.IN_FLIGHT]):
            now = utcnow_iso()
            with conn.transaction():
                conn.execute(
                    """UPDATE attempts SET finished_at = %s, outcome = 'orphaned_by_crash'
                       WHERE job_id = %s AND kind = 'submit' AND finished_at IS NULL""",
                    (now, job.job_id),
                )
                cur = conn.execute(
                    """UPDATE jobs SET state = 'UNKNOWN', attempts = attempts + 1,
                                       current_attempt_token = NULL,
                                       last_error = 'stale IN_FLIGHT swept at resume',
                                       updated_at = %s
                       WHERE job_id = %s AND state = 'IN_FLIGHT'""",
                    (now, job.job_id),
                )
                if cur.rowcount != 1:
                    continue
            self.record_probe(
                job.job_id, outcome="swept_stale_in_flight", kind="sweep", run_id=run_id
            )
            swept.append(self.get_job(job.job_id))
        return swept

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None and not conn.closed:
            conn.close()
            self._local.conn = None
