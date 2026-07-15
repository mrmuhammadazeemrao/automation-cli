"""Job execution: claim -> journal intent -> send -> classify -> record.

The ordering is the whole design. For every attempt:

  1. CAS-claim the job with a fencing token (the answer to "two workers pull
     the same message"; the token means a stale worker can't write over the
     new owner's state either).
  2. Commit the attempt-intent row — BEFORE any network I/O. If we die after
     this point, resume finds the evidence, charges the budget, and treats
     the outcome as UNKNOWN.
  3. Wait for the rate-limit gate and token bucket, RE-CHECK the gate (a 429
     may have landed while we waited for a token), re-check the deadline,
     then send.
  4. Classify the outcome (retry.py owns that table).
  5. Record result + state transition in one fenced transaction.

Budget semantics (the part that keeps orders alive):
  - real failures consume attempts; 429s consume nothing;
  - crashed attempts consume attempts (via the resume sweep);
  - running out of TIME leaves the job re-drivable and the run INCOMPLETE;
  - running out of ATTEMPTS asks the server one final time before declaring
    FAILED_PERMANENT, because a 500 can fire after the side effect.

A database transaction is never held across an HTTP call, and an AMBIGUOUS
outcome is never retried without reconciling first.
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from . import jsonlog
from .client import ServiceClient
from .ratelimit import PauseGate, TokenBucket, sliced_wait
from .reconcile import Resolution, Trust404, final_probe_before_failing, reconcile_one
from .retry import Class, RetryPolicy, classify_exception, classify_response
from .state import JobState
from .store import StaleClaimError, Store

CRASH_ENV_VAR = "AUTOMATION_CLI_CRASH_AFTER"
DEFAULT_RETRY_AFTER = 1.0   # seconds, when a 429 arrives without a Retry-After header
PENDING_POLL_INTERVAL = 1.0  # seconds between polls of a server-side pending job
GATE_META_KEY = "rate_gate_until_epoch"


def maybe_crash(point: str) -> None:
    """Deterministic crash injection for crash-window tests (and nothing else).

    os._exit skips every finally/atexit handler — as close to kill -9 as a
    process can do to itself. The state on disk at this moment is exactly what
    a crash would leave behind; that is the point.
    """
    if os.environ.get(CRASH_ENV_VAR) == point:
        os._exit(137)


@dataclass
class RunMetrics:
    """Aggregated per-run observability, reported in the result summary."""

    attempts: int = 0
    by_class: dict[str, int] = field(default_factory=dict)
    latencies_ms: list[float] = field(default_factory=list)
    rate_limit_hits: int = 0
    idempotent_replays_observed: int = 0
    rate_paused_s: float = 0.0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def observe(self, klass: str, latency_s: float | None, replay: bool) -> None:
        with self._lock:
            self.attempts += 1
            self.by_class[klass] = self.by_class.get(klass, 0) + 1
            if latency_s is not None:
                self.latencies_ms.append(latency_s * 1000.0)
            if replay:
                self.idempotent_replays_observed += 1

    def add_pause(self, seconds: float) -> None:
        with self._lock:
            self.rate_paused_s += seconds

    def snapshot(self) -> dict:
        with self._lock:
            lat = sorted(self.latencies_ms)

            def pct(p: float) -> float | None:
                if not lat:
                    return None
                return round(lat[min(len(lat) - 1, int(p * len(lat)))], 1)

            return {
                "attempts": self.attempts,
                "by_class": dict(sorted(self.by_class.items())),
                "latency_ms_p50": pct(0.50),
                "latency_ms_p95": pct(0.95),
                "rate_limit_hits": self.rate_limit_hits,
                "idempotent_replays_observed": self.idempotent_replays_observed,
                "rate_paused_s": round(self.rate_paused_s, 2),
            }


@dataclass
class RunStats:
    final_states: dict[str, str] = field(default_factory=dict)  # job_id -> state
    claimed_elsewhere: int = 0
    worker_errors: int = 0
    interrupted: bool = False
    metrics: RunMetrics = field(default_factory=RunMetrics)


def run_jobs(
    store: Store,
    client: ServiceClient,
    job_ids: list[str],
    *,
    policy: RetryPolicy,
    bucket: TokenBucket,
    gate: PauseGate,
    shutdown: threading.Event,
    concurrency: int,
    run_id: str | None = None,
    trust: Trust404 = Trust404.ALWAYS,
) -> RunStats:
    stats = RunStats()
    lock = threading.Lock()

    def _one(job_id: str) -> None:
        # One job's bug must not destroy the whole run's reporting: isolate,
        # log, count. The job's committed state is whatever it last reached.
        try:
            final = _run_job(
                store, client, job_id, policy, bucket, gate, shutdown,
                run_id, trust, stats.metrics,
            )
        except Exception as exc:
            jsonlog.error(
                "worker_error", job_id=job_id,
                error=jsonlog.redact(f"{type(exc).__name__}: {exc}"),
            )
            with lock:
                stats.worker_errors += 1
            return
        with lock:
            if final == "claimed_elsewhere":
                stats.claimed_elsewhere += 1
            else:
                stats.final_states[job_id] = final

    with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="worker") as pool:
        futures = [pool.submit(_one, job_id) for job_id in job_ids]
        for f in futures:
            f.result()

    stats.interrupted = shutdown.is_set()
    return stats


def _sync_gate_from_store(store: Store, gate: PauseGate) -> None:
    """Cross-process rate limiting: 429 deadlines are persisted in the state DB
    so concurrent CLI processes on the same DB respect each other's throttles.
    (Wall-clock by necessity — monotonic clocks do not cross processes.)"""
    value = store.get_meta(GATE_META_KEY)
    if value:
        try:
            remaining = float(value) - time.time()
        except ValueError:
            return
        if remaining > 0:
            gate.pause_for(remaining)


def _persist_gate(store: Store, retry_after: float) -> None:
    until = time.time() + retry_after
    existing = store.get_meta(GATE_META_KEY)
    try:
        if existing and float(existing) >= until:
            return
    except ValueError:
        pass
    store.set_meta(GATE_META_KEY, str(until))


def _run_job(
    store: Store,
    client: ServiceClient,
    job_id: str,
    policy: RetryPolicy,
    bucket: TokenBucket,
    gate: PauseGate,
    shutdown: threading.Event,
    run_id: str | None,
    trust: Trust404,
    metrics: RunMetrics,
) -> str:
    rng = random.Random()
    started = time.monotonic()
    # Time spent obeying rate limits (gate, bucket, 429-scheduled waits) is
    # flow control, not failure — it must not burn the elapsed budget, or a
    # polite server saying "slow down" could kill an order with zero errors.
    rate_paused = 0.0
    last_wait_was_rate_limit = False

    def wall() -> float:
        return time.monotonic() - started

    def out_of_time() -> bool:
        return policy.out_of_time(wall() - rate_paused, wall())

    while True:
        job = store.get_job(job_id)

        if job.state in (JobState.SUCCEEDED, JobState.FAILED_PERMANENT):
            return job.state.value
        if shutdown.is_set():
            return job.state.value  # state is committed; `resume` picks it up

        if job.state == JobState.UNKNOWN:
            _, resolution = reconcile_one(store, client, job, trust=trust, run_id=run_id)
            if resolution == Resolution.PENDING:
                # The server is still working on it. Poll until it turns
                # terminal or we run out of time (re-drivable either way).
                if out_of_time():
                    return JobState.UNKNOWN.value
                if sliced_wait(PENDING_POLL_INTERVAL, shutdown):
                    return JobState.UNKNOWN.value
                continue
            if resolution in (Resolution.UNRESOLVED, Resolution.UNTRUSTED_404):
                return JobState.UNKNOWN.value  # operator needed; exit code 4
            continue  # FOUND / FAILED / NOT_FOUND: loop re-reads the new state

        if job.state == JobState.RETRY_WAIT:
            if policy.attempts_exhausted(job.attempts):
                # The failure budget is spent — but a 500 can fire AFTER the
                # side effect, so ask the server once before giving up.
                probe = final_probe_before_failing(store, client, job, trust=trust, run_id=run_id)
                if probe == "completed":
                    store.transition(job.job_id, JobState.RETRY_WAIT, JobState.SUCCEEDED)
                    jsonlog.info(
                        "exhausted_but_completed", job_id=job.job_id,
                        idempotency_key=job.idempotency_key,
                        state_from="RETRY_WAIT", state_to="SUCCEEDED",
                    )
                elif probe in ("failed", "not_found"):
                    store.transition(
                        job.job_id, JobState.RETRY_WAIT, JobState.FAILED_PERMANENT,
                        last_error=f"retry budget exhausted after {job.attempts} attempts"
                                   f" (final probe: {probe})",
                    )
                    jsonlog.warning(
                        "budget_exhausted", job_id=job.job_id,
                        idempotency_key=job.idempotency_key, attempts=job.attempts,
                        final_probe=probe,
                    )
                else:
                    # Unreachable: we can prove neither success nor absence.
                    # FAILED_PERMANENT would be a guess; stay re-drivable.
                    jsonlog.warning(
                        "budget_exhausted_unverified", job_id=job.job_id,
                        idempotency_key=job.idempotency_key,
                        hint="final probe unreachable; job left re-drivable",
                    )
                    return JobState.RETRY_WAIT.value
                continue
            if out_of_time():
                jsonlog.warning(
                    "out_of_time", job_id=job.job_id, idempotency_key=job.idempotency_key,
                    state=job.state.value, hint="re-drivable via resume; run is INCOMPLETE",
                )
                return job.state.value
            wait = _seconds_until(job.next_attempt_at)
            if wait > 0:
                if last_wait_was_rate_limit:
                    rate_paused += wait
                    metrics.add_pause(wait)
                if sliced_wait(wait, shutdown):
                    return JobState.RETRY_WAIT.value

        if job.state == JobState.PENDING and out_of_time():
            return job.state.value

        # Politeness before every send: shared 429 gate first, then the
        # bucket — then the gate AGAIN, because a 429 may have arrived while
        # we were waiting for a token. Send only when both are clear at once.
        politeness_started = time.monotonic()
        while True:
            _sync_gate_from_store(store, gate)
            if not gate.wait_until_open(shutdown) or not bucket.acquire(shutdown):
                paused = time.monotonic() - politeness_started
                rate_paused += paused
                metrics.add_pause(paused)
                return store.get_job(job_id).state.value
            _sync_gate_from_store(store, gate)
            if gate.seconds_remaining() <= 0:
                break
        paused = time.monotonic() - politeness_started
        rate_paused += paused
        metrics.add_pause(paused)

        # Deadline check immediately before the send — the politeness waits
        # above may have taken arbitrarily long.
        if out_of_time():
            jsonlog.warning(
                "out_of_time_before_send", job_id=job.job_id,
                idempotency_key=job.idempotency_key, state=job.state.value,
            )
            return store.get_job(job_id).state.value

        claim = store.claim_and_record_intent(job_id, run_id)
        if claim is None:
            return "claimed_elsewhere"  # another worker/process won the CAS
        maybe_crash("after-intent")

        # The claim itself can block on a busy database (up to the busy
        # timeout), so re-check the gate and the deadline between claiming and
        # sending. If either closed in the meantime, abort the attempt: no
        # send, no budget, the intent row closed out honestly.
        if gate.seconds_remaining() > 0 or out_of_time():
            timed_out = out_of_time()
            store.finish_attempt(
                job_id, claim,
                new_state=JobState.RETRY_WAIT,
                outcome="aborted_before_send: rate gate or deadline closed after claim",
                next_attempt_at=_iso_in(0.0),
                counts_toward_budget=False,
            )
            jsonlog.info(
                "attempt_aborted_before_send", job_id=job.job_id,
                idempotency_key=job.idempotency_key, attempt=claim.attempt_no,
            )
            if timed_out:
                return JobState.RETRY_WAIT.value
            continue

        send_started = time.monotonic()
        latency: float | None = None
        replay = False
        try:
            resp = client.submit(job.idempotency_key, job.payload_json)
            latency = time.monotonic() - send_started
            replay = resp.headers.get("X-Idempotent-Replay") == "true"
            verdict = classify_response(resp, job.idempotency_key)
            http_status: int | None = resp.status_code
        except Exception as exc:  # classified, never blindly retried
            verdict = classify_exception(exc)
            http_status = None
        maybe_crash("after-send-before-record")
        metrics.observe(verdict.klass.value, latency, replay)

        # Exception text can carry anything (URLs, headers) — scrub before it
        # reaches logs, stdout, or the database.
        reason = jsonlog.redact(verdict.reason)
        jsonlog.info(
            "attempt_result",
            job_id=job.job_id, idempotency_key=job.idempotency_key, attempt=claim.attempt_no,
            http_status=http_status, classification=verdict.klass.value, reason=reason,
        )
        sanitized_json = (
            json.dumps(verdict.parsed.sanitized)
            if verdict.parsed and verdict.parsed.sanitized else None
        )

        try:
            if verdict.klass == Class.SUCCESS:
                store.finish_attempt(
                    job_id, claim,
                    new_state=JobState.SUCCEEDED, outcome=reason, http_status=http_status,
                    response_json=sanitized_json,
                    service_job_id=verdict.parsed.service_job_id if verdict.parsed else None,
                )
                jsonlog.info(
                    "job_succeeded", job_id=job.job_id, idempotency_key=job.idempotency_key,
                    state_from="IN_FLIGHT", state_to="SUCCEEDED", attempt=claim.attempt_no,
                )
                continue

            if verdict.klass == Class.PENDING:
                # Accepted but not finished: not a failure (no budget), not a
                # success (no celebration). Wait in UNKNOWN and poll.
                store.finish_attempt(
                    job_id, claim,
                    new_state=JobState.UNKNOWN, outcome=reason, http_status=http_status,
                    response_json=sanitized_json, counts_toward_budget=False,
                )
                jsonlog.info(
                    "job_accepted_pending", job_id=job.job_id,
                    idempotency_key=job.idempotency_key,
                    state_from="IN_FLIGHT", state_to="UNKNOWN", reason=reason,
                )
                continue

            if verdict.klass == Class.PERMANENT:
                store.finish_attempt(
                    job_id, claim,
                    new_state=JobState.FAILED_PERMANENT, outcome=reason,
                    http_status=http_status, response_json=sanitized_json, last_error=reason,
                )
                jsonlog.warning(
                    "job_failed_permanent", job_id=job.job_id,
                    idempotency_key=job.idempotency_key,
                    state_from="IN_FLIGHT", state_to="FAILED_PERMANENT", reason=reason,
                )
                continue

            if verdict.klass == Class.AMBIGUOUS:
                store.finish_attempt(
                    job_id, claim,
                    new_state=JobState.UNKNOWN, outcome=reason,
                    http_status=http_status, last_error=reason,
                )
                jsonlog.warning(
                    "job_outcome_unknown", job_id=job.job_id,
                    idempotency_key=job.idempotency_key,
                    state_from="IN_FLIGHT", state_to="UNKNOWN", reason=reason,
                )
                continue  # loop reconciles; never a blind resend

            # RETRYABLE from here down.
            if verdict.rate_limited:
                retry_after = (
                    verdict.retry_after if verdict.retry_after is not None
                    else DEFAULT_RETRY_AFTER
                )
                gate.pause_for(retry_after)      # one 429 pauses this pool...
                _persist_gate(store, retry_after)  # ...and every other process on this DB
                with metrics._lock:
                    metrics.rate_limit_hits += 1
                store.finish_attempt(
                    job_id, claim,
                    new_state=JobState.RETRY_WAIT, outcome=reason, http_status=http_status,
                    next_attempt_at=_iso_in(retry_after),
                    counts_toward_budget=False,  # flow control, not failure
                )
                jsonlog.info(
                    "rate_limited", job_id=job.job_id, idempotency_key=job.idempotency_key,
                    retry_after_s=retry_after, state_from="IN_FLIGHT", state_to="RETRY_WAIT",
                )
                last_wait_was_rate_limit = True  # the scheduled wait is flow control too
                continue

            last_wait_was_rate_limit = False
            delay = policy.backoff_delay(job.attempts + 1, rng)
            store.finish_attempt(
                job_id, claim,
                new_state=JobState.RETRY_WAIT, outcome=reason, http_status=http_status,
                next_attempt_at=_iso_in(delay), last_error=reason,
            )
            jsonlog.info(
                "retry_scheduled", job_id=job.job_id, idempotency_key=job.idempotency_key,
                attempt=claim.attempt_no, backoff_ms=round(delay * 1000),
                state_from="IN_FLIGHT", state_to="RETRY_WAIT", reason=reason,
            )
            # The RETRY_WAIT branch at the top of the loop performs the actual
            # wait (and re-checks budgets) so resume-time and in-run waits
            # share code.
        except StaleClaimError:
            # Our claim was swept and the job reclaimed while we were talking
            # to the network. The new owner's record stands; ours is refused.
            jsonlog.warning(
                "lost_claim", job_id=job.job_id, idempotency_key=job.idempotency_key,
                attempt=claim.attempt_no,
            )
            return "claimed_elsewhere"


def _iso_in(seconds: float) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat(timespec="milliseconds")


def _seconds_until(iso_ts: str | None) -> float:
    if not iso_ts:
        return 0.0
    try:
        due = datetime.fromisoformat(iso_ts)
    except ValueError:
        return 0.0
    return max(0.0, (due - datetime.now(UTC)).total_seconds())
