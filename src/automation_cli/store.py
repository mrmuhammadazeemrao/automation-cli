"""SQLite state store: the write-ahead intent journal and the audit trail.

Design rules this module enforces:

- Business identity is the caller-supplied ``client_order_id`` (UNIQUE). The
  payload hash detects *conflicting* resubmissions of the same id; it is never
  used as identity, because two intentionally identical orders are still two
  orders, and a cosmetic payload change must not mint a second execution.
- The job row (with its client-generated idempotency key) is committed BEFORE
  any network I/O for that job.
- Claiming a job is a compare-and-swap UPDATE guarded by the current state,
  and every claim carries a fencing token: an outcome can only be recorded by
  the worker that owns the CURRENT attempt. A stale worker whose claim was
  swept and reclaimed cannot write over the new owner's state.
- A transaction is never held across an HTTP call.
- The ``attempts`` table records every network interaction (submissions,
  reconcile probes, sweeps) with the run id that performed it.
- State files are created 0600: they hold order data and must not be
  world-readable. (They are still plaintext; see README assumptions.)
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from .state import JobState, assert_transition

_SCHEMA = """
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
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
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


class StaleClaimError(Exception):
    """A worker tried to record an outcome for an attempt it no longer owns
    (its claim was swept and the job was reclaimed). The write was refused."""


def utcnow_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def canonical_payload(payload: dict) -> str:
    # allow_nan=False: NaN/Infinity are not JSON and must never reach the wire.
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def payload_hash(payload: dict) -> str:
    return hashlib.sha256(canonical_payload(payload).encode()).hexdigest()


@dataclass(frozen=True)
class Claim:
    attempt_no: int
    token: str


@dataclass(frozen=True)
class JobRow:
    job_id: str
    client_order_id: str
    idempotency_key: str
    payload_json: str
    payload_hash: str
    state: JobState
    attempts: int
    next_attempt_at: str | None
    service_job_id: str | None
    last_error: str | None
    created_at: str
    updated_at: str

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> JobRow:
        return cls(
            job_id=row["job_id"],
            client_order_id=row["client_order_id"],
            idempotency_key=row["idempotency_key"],
            payload_json=row["payload_json"],
            payload_hash=row["payload_hash"],
            state=JobState(row["state"]),
            attempts=row["attempts"],
            next_attempt_at=row["next_attempt_at"],
            service_job_id=row["service_job_id"],
            last_error=row["last_error"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )


class Store:
    """One SQLite file; one connection per thread; explicit transactions only."""

    def __init__(self, path: str | Path):
        self.path = str(Path(path).expanduser())
        parent = Path(self.path).parent
        if parent and not parent.exists():
            parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._create_private(self.path)
        self._local = threading.local()
        conn = self._conn()
        self._ensure_wal(conn)
        self._check_schema_compat(conn)
        conn.executescript(_SCHEMA)

    @staticmethod
    def _create_private(path: str) -> None:
        """Create the DB file 0600 before SQLite touches it; the WAL/SHM
        side files inherit the main file's permissions. O_CREAT without
        O_EXCL: two processes may race to create the same DB, and the loser
        must open it, not crash."""
        fd = os.open(path, os.O_CREAT | os.O_WRONLY, 0o600)
        os.close(fd)
        os.chmod(path, 0o600)

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            # isolation_level=None -> autocommit; transactions are explicit BEGIN IMMEDIATE.
            conn = sqlite3.connect(self.path, isolation_level=None, timeout=10.0)
            conn.row_factory = sqlite3.Row
            # busy_timeout FIRST: every later statement must wait politely on
            # a concurrent writer instead of failing with SQLITE_BUSY.
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA synchronous=FULL")
            self._local.conn = conn
        return conn

    @staticmethod
    def _check_schema_compat(conn: sqlite3.Connection) -> None:
        """A state file from an incompatible version must fail with a clear
        message, not a raw OperationalError mid-run."""
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        if "jobs" in tables:
            columns = {r[1] for r in conn.execute("PRAGMA table_info(jobs)")}
            if "client_order_id" not in columns:
                raise RuntimeError(
                    "this state file was created by an incompatible older version "
                    "of automation-cli; move it aside (or point --db elsewhere) and resubmit"
                )

    @staticmethod
    def _ensure_wal(conn: sqlite3.Connection) -> None:
        """Switch the database file to WAL once (the mode is persistent).

        The delete->WAL conversion needs a moment of exclusivity and can
        return SQLITE_BUSY *without* consulting the busy handler when two
        fresh processes race to create the same database — so this one
        statement gets an explicit retry loop.
        """
        for _ in range(200):
            try:
                if conn.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal":
                    return
            except sqlite3.OperationalError:
                pass
            time.sleep(0.01)
        raise sqlite3.OperationalError(f"could not enable WAL on {conn}")

    # -- ingestion ------------------------------------------------------------

    def insert_job(self, payload: dict) -> tuple[JobRow, str]:
        """Insert a job keyed by its client_order_id.

        Returns (row, disposition):
          "inserted"  — new job
          "duplicate" — same id, same payload: a safe no-op (fat-finger rerun)
          "conflict"  — same id, DIFFERENT payload: refused; the caller must
                        not silently execute either version
        The UNIQUE constraint makes the decision atomic — never SELECT-then-INSERT.
        """
        conn = self._conn()
        now = utcnow_iso()
        order_id = payload["client_order_id"]
        phash = payload_hash(payload)
        cur = conn.execute(
            """INSERT INTO jobs
                 (job_id, client_order_id, idempotency_key, payload_json, payload_hash,
                  state, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?)
               ON CONFLICT(client_order_id) DO NOTHING""",
            (str(uuid.uuid4()), order_id, str(uuid.uuid4()),
             canonical_payload(payload), phash, now, now),
        )
        inserted = cur.rowcount == 1
        row = conn.execute(
            "SELECT * FROM jobs WHERE client_order_id = ?", (order_id,)
        ).fetchone()
        job = JobRow.from_row(row)
        if inserted:
            return job, "inserted"
        if row["payload_hash"] != phash:
            return job, "conflict"
        return job, "duplicate"

    # -- claiming (the race-condition answer) ----------------------------------

    def claim_and_record_intent(self, job_id: str, run_id: str | None = None) -> Claim | None:
        """Atomically claim a job and journal the attempt intent, pre-send.

        Returns a Claim (attempt number + fencing token), or None if another
        worker holds the job or it is already terminal. The CAS UPDATE is the
        lock; the token is the fence: only the holder of the CURRENT token can
        record this attempt's outcome. Committed BEFORE the HTTP request so a
        crash mid-send leaves evidence that the request may have gone out.
        """
        conn = self._conn()
        now = utcnow_iso()
        token = str(uuid.uuid4())
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur = conn.execute(
                """UPDATE jobs SET state = 'IN_FLIGHT', current_attempt_token = ?, updated_at = ?
                   WHERE job_id = ? AND state IN ('PENDING', 'RETRY_WAIT')""",
                (token, now, job_id),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                return None
            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 FROM attempts WHERE job_id = ?",
                (job_id,),
            ).fetchone()[0]
            conn.execute(
                """INSERT INTO attempts
                     (job_id, attempt_no, attempt_token, run_id, kind, started_at)
                   VALUES (?, ?, ?, ?, 'submit', ?)""",
                (job_id, attempt_no, token, run_id, now),
            )
            conn.execute("COMMIT")
            return Claim(attempt_no=attempt_no, token=token)
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    # -- recording outcomes -----------------------------------------------------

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
        """Record an attempt result and the job's state transition atomically.

        Both writes are fenced on the claim token: if the job was swept and
        reclaimed while this worker was talking to the network, the token no
        longer matches, nothing is written, and StaleClaimError tells the
        worker it lost ownership.
        """
        job = self.get_job(job_id)
        assert_transition(job.state, new_state)
        conn = self._conn()
        now = utcnow_iso()
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur = conn.execute(
                """UPDATE attempts
                   SET finished_at = ?, outcome = ?, http_status = ?, response_json = ?
                   WHERE job_id = ? AND attempt_no = ? AND attempt_token = ?
                     AND finished_at IS NULL""",
                (now, outcome, http_status, response_json, job_id, claim.attempt_no, claim.token),
            )
            if cur.rowcount != 1:
                raise StaleClaimError(f"attempt {claim.attempt_no} of job {job_id} is not ours")
            cur = conn.execute(
                """UPDATE jobs SET state = ?, attempts = attempts + ?, next_attempt_at = ?,
                                   current_attempt_token = NULL,
                                   service_job_id = COALESCE(?, service_job_id),
                                   last_error = ?, updated_at = ?
                   WHERE job_id = ? AND state = ? AND current_attempt_token = ?""",
                (
                    new_state.value,
                    1 if counts_toward_budget else 0,  # 429s are flow control, not failures
                    next_attempt_at,
                    service_job_id,
                    last_error,
                    now,
                    job_id,
                    job.state.value,
                    claim.token,
                ),
            )
            if cur.rowcount != 1:
                raise StaleClaimError(f"job {job_id} was reclaimed; refusing to record")
            conn.execute("COMMIT")
        except StaleClaimError:
            conn.execute("ROLLBACK")
            raise
        except BaseException:
            conn.execute("ROLLBACK")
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
        """CAS state transition without an attempt row (used by sweeps/reconcile).

        Deliberately unfenced: every call site transitions FROM a state with no
        live owner (UNKNOWN, RETRY_WAIT after exhaustion). Never call this with
        an IN_FLIGHT source — that would bypass the claim fence; outcomes for
        live attempts go through finish_attempt.
        """
        assert_transition(src, dst)
        conn = self._conn()
        cur = conn.execute(
            """UPDATE jobs SET state = ?, next_attempt_at = ?, last_error = ?,
                               current_attempt_token = NULL,
                               service_job_id = COALESCE(?, service_job_id), updated_at = ?
               WHERE job_id = ? AND state = ?""",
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
        """Journal a reconcile probe or sweep event — part of the audit trail."""
        conn = self._conn()
        now = utcnow_iso()
        conn.execute("BEGIN IMMEDIATE")
        try:
            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 FROM attempts WHERE job_id = ?",
                (job_id,),
            ).fetchone()[0]
            conn.execute(
                """INSERT INTO attempts
                     (job_id, attempt_no, run_id, kind, started_at, finished_at,
                      outcome, http_status, response_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (job_id, attempt_no, run_id, kind, now, now, outcome, http_status, response_json),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    # -- runs & meta -------------------------------------------------------------

    def record_run_start(self, run_id: str, command: str, policy: dict) -> None:
        self._conn().execute(
            "INSERT OR REPLACE INTO runs (run_id, command, policy_json, started_at)"
            " VALUES (?, ?, ?, ?)",
            (run_id, command, json.dumps(policy, default=str), utcnow_iso()),
        )

    def record_run_finish(self, run_id: str) -> None:
        self._conn().execute(
            "UPDATE runs SET finished_at = ? WHERE run_id = ?", (utcnow_iso(), run_id)
        )

    def get_meta(self, key: str) -> str | None:
        row = self._conn().execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        self._conn().execute(
            "INSERT INTO meta (key, value) VALUES (?, ?)"
            " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    # -- queries ------------------------------------------------------------------

    def get_job(self, job_id: str) -> JobRow:
        row = self._conn().execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(f"no such job: {job_id}")
        return JobRow.from_row(row)

    def find_job(self, ref: str) -> JobRow | None:
        """Look a job up by client_order_id, idempotency key, or job id."""
        row = self._conn().execute(
            "SELECT * FROM jobs WHERE client_order_id = ? OR idempotency_key = ? OR job_id = ?",
            (ref, ref, ref),
        ).fetchone()
        return JobRow.from_row(row) if row else None

    def jobs_in_states(self, states: list[JobState]) -> list[JobRow]:
        marks = ",".join("?" for _ in states)
        rows = self._conn().execute(
            f"SELECT * FROM jobs WHERE state IN ({marks}) ORDER BY created_at",
            [s.value for s in states],
        ).fetchall()
        return [JobRow.from_row(r) for r in rows]

    def all_jobs(self) -> list[JobRow]:
        rows = self._conn().execute("SELECT * FROM jobs ORDER BY created_at").fetchall()
        return [JobRow.from_row(r) for r in rows]

    def states_for(self, job_ids: list[str]) -> list[str]:
        if not job_ids:
            return []
        marks = ",".join("?" for _ in job_ids)
        rows = self._conn().execute(
            f"SELECT state FROM jobs WHERE job_id IN ({marks})", job_ids
        ).fetchall()
        return [r["state"] for r in rows]

    def counts_by_state(self) -> dict[str, int]:
        rows = self._conn().execute(
            "SELECT state, COUNT(*) AS n FROM jobs GROUP BY state"
        ).fetchall()
        return {r["state"]: r["n"] for r in rows}

    def attempts_for(self, job_id: str) -> list[dict]:
        rows = self._conn().execute(
            "SELECT * FROM attempts WHERE job_id = ? ORDER BY attempt_no", (job_id,)
        ).fetchall()
        return [dict(r) for r in rows]

    def sweep_stale_in_flight(self, run_id: str | None = None) -> list[JobRow]:
        """IN_FLIGHT rows found at resume-time belonged to a run that died
        mid-attempt (resume holds the exclusive run lock, so no live owner
        exists). The orphaned attempt is finalized and CHARGED TO THE BUDGET —
        a crash-before-outcome attempt may have reached the server, and a
        budget that forgets crashed attempts is not a budget. The job goes to
        UNKNOWN for reconciliation; nothing is ever blindly resent.
        """
        conn = self._conn()
        swept = []
        for job in self.jobs_in_states([JobState.IN_FLIGHT]):
            now = utcnow_iso()
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    """UPDATE attempts SET finished_at = ?, outcome = 'orphaned_by_crash'
                       WHERE job_id = ? AND kind = 'submit' AND finished_at IS NULL""",
                    (now, job.job_id),
                )
                cur = conn.execute(
                    """UPDATE jobs SET state = 'UNKNOWN', attempts = attempts + 1,
                                       current_attempt_token = NULL,
                                       last_error = 'stale IN_FLIGHT swept at resume',
                                       updated_at = ?
                       WHERE job_id = ? AND state = 'IN_FLIGHT'""",
                    (now, job.job_id),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    continue
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            self.record_probe(
                job.job_id, outcome="swept_stale_in_flight", kind="sweep", run_id=run_id
            )
            swept.append(self.get_job(job.job_id))
        return swept

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None
