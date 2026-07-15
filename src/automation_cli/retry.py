"""Outcome classification and backoff policy.

This module is deliberately hand-rolled instead of using a retry library:
classifying WHICH failures are safe to retry is the core correctness decision
of this tool, and a `@retry` decorator hides exactly that decision. Retrying
is the easy part; knowing when you are *allowed* to is the job.

The five classes:

  SUCCESS    — 2xx AND the body passes the response contract with a terminal
               success status. Anything less is not proof of success.
  PENDING    — the server accepted the work and says it is still running
               (202/200 with queued/pending status). Not a failure, not a
               success: the job waits and is polled via reconciliation.
  RETRYABLE  — the request was definitely not processed (connect failed) or
               the server said "try again" (5xx, 429). Retrying with the SAME
               idempotency key is safe. (A 500 could in theory fire after the
               side effect; retries reuse the key, and if the attempt budget
               runs out we reconcile before declaring failure.)
  AMBIGUOUS  — the request may have been processed but we cannot prove it:
               read timeout, connection dropped after the request was sent,
               a 2xx that fails the response contract. Retrying here is how
               money moves twice. These go to UNKNOWN and are RECONCILED,
               never blindly resent.
  PERMANENT  — the server understood us and said no (4xx, or a terminal
               business failure in the body). Retrying cannot change the answer.

429 is classified RETRYABLE but flagged `rate_limited`: it consumes no budget
of any kind (rate limiting is flow control, not failure) and carries Retry-After.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from enum import Enum

import httpx

from .contract import BodyKind, ParsedBody, parse_job_body

RETRY_AFTER_CAP = 3600.0  # obey the server, but not into next week


class Class(Enum):
    SUCCESS = "success"
    PENDING = "pending"
    RETRYABLE = "retryable"
    AMBIGUOUS = "ambiguous"
    PERMANENT = "permanent"


@dataclass(frozen=True)
class Verdict:
    klass: Class
    reason: str
    rate_limited: bool = False
    retry_after: float | None = None
    parsed: ParsedBody | None = None  # contract-validated body, when there is one


# Exception type -> (class, why). Table-driven so the policy is one screen.
_EXCEPTION_TABLE: list[tuple[type[Exception], Class, str]] = [
    # TCP connect never completed: the request cannot have reached the service.
    (httpx.ConnectError, Class.RETRYABLE, "connect_error: request never sent"),
    (httpx.ConnectTimeout, Class.RETRYABLE, "connect_timeout: request never sent"),
    # The request went out; the answer never came back. Two-generals territory.
    (httpx.ReadTimeout, Class.AMBIGUOUS, "read_timeout: request sent, outcome unconfirmed"),
    (httpx.WriteTimeout, Class.AMBIGUOUS, "write_timeout: request partially sent"),
    (httpx.RemoteProtocolError, Class.AMBIGUOUS, "disconnect: server closed mid-exchange"),
    (httpx.ReadError, Class.AMBIGUOUS, "read_error: connection lost after send"),
    # Pool timeouts happen entirely client-side, before any bytes leave.
    (httpx.PoolTimeout, Class.RETRYABLE, "pool_timeout: request never sent"),
]

_RETRYABLE_STATUSES = {500, 502, 503, 504}


def classify_exception(exc: Exception) -> Verdict:
    for etype, klass, reason in _EXCEPTION_TABLE:
        if isinstance(exc, etype):
            return Verdict(klass, reason)
    # An exception we did not anticipate gives us no proof the request was not
    # processed — the only safe default is AMBIGUOUS, not retry.
    return Verdict(Class.AMBIGUOUS, f"unexpected_error: {type(exc).__name__}: {exc}")


def classify_response(resp: httpx.Response, expected_key: str) -> Verdict:
    status = resp.status_code

    if status == 429:
        return Verdict(
            Class.RETRYABLE, "rate_limited: server asked us to slow down",
            rate_limited=True, retry_after=parse_retry_after(resp.headers.get("Retry-After")),
        )

    if status in _RETRYABLE_STATUSES:
        return Verdict(Class.RETRYABLE, f"http_{status}: transient server error")

    if status == 409:
        # Some APIs answer a duplicate idempotency key with 409 instead of a
        # replay. That is success-in-disguise: reconcile by key and adopt.
        return Verdict(Class.AMBIGUOUS, "http_409: key already known to server, reconcile to adopt")

    if 200 <= status < 300:
        parsed = parse_job_body(resp, expected_key)
        if parsed.kind == BodyKind.SUCCESS:
            return Verdict(Class.SUCCESS, "confirmed: contract-valid terminal success",
                           parsed=parsed)
        if parsed.kind == BodyKind.IN_PROGRESS:
            return Verdict(Class.PENDING, parsed.reason, parsed=parsed)
        if parsed.kind == BodyKind.FAILED:
            return Verdict(Class.PERMANENT, parsed.reason, parsed=parsed)
        # INVALID: a 200 status line proves nothing if the body fails the
        # contract — this is the mid-response-disconnect case, and trusting it
        # is how a partially-received "success" double-spends.
        return Verdict(Class.AMBIGUOUS, parsed.reason, parsed=parsed)

    if 400 <= status < 500:
        return Verdict(
            Class.PERMANENT, f"http_{status}: rejected, retrying cannot change the answer"
        )

    return Verdict(Class.AMBIGUOUS, f"http_{status}: unrecognized status, treating as unconfirmed")


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After per RFC 9110: delta-seconds or an HTTP-date. Defensive:
    non-finite ('1e309'), negative, or unparseable values are ignored, and the
    result is capped — a hostile header must not stall the client for a week."""
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            due = parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
        if due.tzinfo is None:
            due = due.replace(tzinfo=UTC)
        seconds = (due - datetime.now(UTC)).total_seconds()
    if not math.isfinite(seconds):
        return None
    return min(max(0.0, seconds), RETRY_AFTER_CAP)


@dataclass(frozen=True)
class RetryPolicy:
    """Three budgets with different jobs:

    max_attempts — the FAILURE budget. Only real failed attempts consume it
      (429s never; crashed attempts do, via the resume sweep). Exhaustion is
      terminal, but only after a final reconcile probe agrees the work did
      not land.
    max_elapsed — the per-run soft time budget for failure handling, EXCLUDING
      time spent obeying rate limits. Running out means "stop driving this job
      this run" (re-drivable, exit INCOMPLETE), never FAILED_PERMANENT.
    max_wall — the hard per-job ceiling INCLUDING rate-limit pauses, so a
      pathological server cannot pin a worker forever. Also re-drivable.
    """

    max_attempts: int = 5
    max_elapsed: float = 120.0
    max_wall: float = 600.0
    backoff_base: float = 0.5
    backoff_cap: float = 30.0

    def backoff_delay(self, attempt: int, rng: random.Random) -> float:
        """Exponential backoff with FULL jitter (AWS Architecture Blog, 2015):
        delay = uniform(0, min(cap, base * 2^attempt)). Full jitter decorrelates
        a thundering herd better than equal-jitter for the same p99 latency."""
        ceiling = min(self.backoff_cap, self.backoff_base * (2 ** max(0, attempt - 1)))
        return rng.uniform(0.0, ceiling)

    def attempts_exhausted(self, attempts_used: int) -> bool:
        return attempts_used >= self.max_attempts

    def out_of_time(self, elapsed_minus_pauses: float, wall_elapsed: float) -> bool:
        return elapsed_minus_pauses >= self.max_elapsed or wall_elapsed >= self.max_wall
