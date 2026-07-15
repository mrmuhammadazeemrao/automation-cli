"""Reconciliation: how a job leaves UNKNOWN.

UNKNOWN means "the request may have been processed; we cannot prove it either
way." The way out is asking the service what it knows about our key:

  GET -> completed          adopt the result. SUCCEEDED.
  GET -> failed/rejected    the server terminally refused it. FAILED_PERMANENT.
  GET -> queued/pending     accepted, still running. Stay UNKNOWN and poll.
  GET -> 404, TRUSTED       the job never landed; resubmitting the SAME key is
                            safe. Back to RETRY_WAIT.
  GET -> 404, UNTRUSTED     the server has restarted with a fresh (memory-only)
                            ledger, or its identity changed: this 404 proves
                            nothing, and resubmitting on it is exactly how the
                            same order executes twice. Stay UNKNOWN; an
                            operator must decide (reconcile --accept-404).
  anything else             still ambiguous. Stay UNKNOWN, exit code 4.

A 404 is only evidence of absence if the ledger that answered has not lost
state. We track the server's instance id (from /healthz) in the client DB and
distrust 404s whenever it changes.

No assertions: `assert` disappears under python -O.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum

import httpx

from . import jsonlog
from .client import ServiceClient
from .contract import BodyKind, parse_job_body
from .state import JobState
from .store import JobRow, Store, utcnow_iso


class Resolution(Enum):
    FOUND = "found"                  # -> SUCCEEDED
    FAILED = "failed"                # -> FAILED_PERMANENT
    NOT_FOUND = "not_found"          # trusted 404 -> RETRY_WAIT
    UNTRUSTED_404 = "untrusted_404"  # stays UNKNOWN, operator decision
    PENDING = "pending"              # stays UNKNOWN, poll again
    UNRESOLVED = "unresolved"        # stays UNKNOWN


@dataclass(frozen=True)
class Trust404:
    """Whether a 404 from the status endpoint may authorize resubmission.

    'verify' re-checks the server's instance id AT THE MOMENT a 404 arrives
    (not a snapshot from preflight): if the server restarted mid-run, the 404
    stops proving absence at that instant, and a preflight-time snapshot would
    miss it. 'always' is for servers that expose no identity signal at all
    (documented assumption); 'never' is the operator-must-decide state after a
    detected identity change.
    """

    mode: str  # "always" | "verify" | "never"
    expected_instance: str | None = None

    ALWAYS = None  # set below

    def allows(self, client: ServiceClient) -> bool:
        if self.mode == "always":
            return True
        if self.mode == "never":
            return False
        health = client.preflight()
        return bool(health) and str(health.get("instance")) == self.expected_instance


Trust404.ALWAYS = Trust404(mode="always")


def reconcile_one(
    store: Store,
    client: ServiceClient,
    job: JobRow,
    *,
    trust: Trust404,
    run_id: str | None = None,
) -> tuple[JobState, Resolution]:
    """Resolve one UNKNOWN job. Returns (resulting state, what happened)."""
    if job.state != JobState.UNKNOWN:
        raise ValueError(f"reconcile called on {job.state}")

    try:
        resp = client.get_job(job.idempotency_key)
    except httpx.HTTPError as exc:
        store.record_probe(
            job.job_id, outcome=f"reconcile_unreachable: {type(exc).__name__}", run_id=run_id
        )
        jsonlog.warning(
            "reconcile_unreachable", job_id=job.job_id,
            idempotency_key=job.idempotency_key, error=type(exc).__name__,
        )
        return JobState.UNKNOWN, Resolution.UNRESOLVED

    if resp.status_code == 200:
        parsed = parse_job_body(resp, job.idempotency_key)
        store.record_probe(
            job.job_id, outcome=f"reconcile_{parsed.kind.value}", http_status=200,
            response_json=json.dumps(parsed.sanitized) if parsed.sanitized else None,
            run_id=run_id,
        )
        if parsed.kind == BodyKind.SUCCESS:
            store.transition(
                job.job_id, JobState.UNKNOWN, JobState.SUCCEEDED,
                service_job_id=parsed.service_job_id,
            )
            jsonlog.info(
                "reconciled_found", job_id=job.job_id, idempotency_key=job.idempotency_key,
                state_from="UNKNOWN", state_to="SUCCEEDED",
            )
            return JobState.SUCCEEDED, Resolution.FOUND
        if parsed.kind == BodyKind.FAILED:
            store.transition(
                job.job_id, JobState.UNKNOWN, JobState.FAILED_PERMANENT,
                last_error=parsed.reason,
            )
            jsonlog.warning(
                "reconciled_failed", job_id=job.job_id, idempotency_key=job.idempotency_key,
                state_from="UNKNOWN", state_to="FAILED_PERMANENT", reason=parsed.reason,
            )
            return JobState.FAILED_PERMANENT, Resolution.FAILED
        if parsed.kind == BodyKind.IN_PROGRESS:
            jsonlog.info(
                "reconcile_pending", job_id=job.job_id, idempotency_key=job.idempotency_key,
            )
            return JobState.UNKNOWN, Resolution.PENDING
        return JobState.UNKNOWN, Resolution.UNRESOLVED  # contract-invalid body

    if resp.status_code == 404:
        if not trust.allows(client):
            store.record_probe(
                job.job_id, outcome="reconcile_404_untrusted (server identity changed)",
                http_status=404, run_id=run_id,
            )
            jsonlog.warning(
                "reconcile_404_untrusted", job_id=job.job_id,
                idempotency_key=job.idempotency_key,
                hint="server restarted or changed; run `reconcile --accept-404` after review",
            )
            return JobState.UNKNOWN, Resolution.UNTRUSTED_404
        store.record_probe(
            job.job_id, outcome="reconcile_not_found", http_status=404, run_id=run_id
        )
        store.transition(
            job.job_id, JobState.UNKNOWN, JobState.RETRY_WAIT, next_attempt_at=utcnow_iso()
        )
        jsonlog.info(
            "reconciled_not_found", job_id=job.job_id, idempotency_key=job.idempotency_key,
            state_from="UNKNOWN", state_to="RETRY_WAIT",
        )
        return JobState.RETRY_WAIT, Resolution.NOT_FOUND

    store.record_probe(
        job.job_id, outcome=f"reconcile_error_http_{resp.status_code}",
        http_status=resp.status_code, run_id=run_id,
    )
    jsonlog.warning(
        "reconcile_error", job_id=job.job_id, idempotency_key=job.idempotency_key,
        http_status=resp.status_code,
    )
    return JobState.UNKNOWN, Resolution.UNRESOLVED


def final_probe_before_failing(
    store: Store,
    client: ServiceClient,
    job: JobRow,
    *,
    trust: Trust404,
    run_id: str | None = None,
) -> str:
    """The attempt budget ran out on retryable errors. A 500 can fire AFTER the
    side effect, so we must not declare FAILED_PERMANENT without asking the
    server one last time. Returns 'completed' | 'failed' | 'not_found' |
    'unreachable'. A 404 the server's identity cannot vouch for proves nothing
    and counts as unreachable (the job stays re-drivable, never mislabeled)."""
    try:
        resp = client.get_job(job.idempotency_key)
    except httpx.HTTPError as exc:
        store.record_probe(
            job.job_id, outcome=f"final_probe_unreachable: {type(exc).__name__}", run_id=run_id
        )
        return "unreachable"
    if resp.status_code == 404:
        if not trust.allows(client):
            store.record_probe(
                job.job_id, outcome="final_probe_404_untrusted", http_status=404, run_id=run_id
            )
            return "unreachable"
        store.record_probe(job.job_id, outcome="final_probe_not_found", http_status=404,
                           run_id=run_id)
        return "not_found"
    if resp.status_code == 200:
        parsed = parse_job_body(resp, job.idempotency_key)
        store.record_probe(
            job.job_id, outcome=f"final_probe_{parsed.kind.value}", http_status=200,
            response_json=json.dumps(parsed.sanitized) if parsed.sanitized else None,
            run_id=run_id,
        )
        if parsed.kind == BodyKind.SUCCESS:
            return "completed"
        if parsed.kind == BodyKind.FAILED:
            return "failed"
    store.record_probe(
        job.job_id, outcome=f"final_probe_http_{resp.status_code}",
        http_status=resp.status_code, run_id=run_id,
    )
    return "unreachable"


def resolve_all_unknowns(
    store: Store, client: ServiceClient, *, trust: Trust404, run_id: str | None = None
) -> dict[str, int]:
    """Reconcile every UNKNOWN job. Used by the `reconcile` subcommand and by resume."""
    outcomes = dict.fromkeys([r.value for r in Resolution], 0)
    for job in store.jobs_in_states([JobState.UNKNOWN]):
        _, resolution = reconcile_one(store, client, job, trust=trust, run_id=run_id)
        outcomes[resolution.value] += 1
    return outcomes
