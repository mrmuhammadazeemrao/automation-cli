"""The service response contract, validated in exactly one place.

A 2xx status line is transport-level noise. What the money cares about is the
BUSINESS status in the body, and it has three shapes:

  completed              -> the order executed. The only terminal success.
  queued/pending/...     -> the server accepted the work but has not finished
                            it. NOT success; poll until it is terminal.
  failed/rejected/...    -> the server terminally refused or failed the order.

Anything else (unparseable body, missing/unknown status, wrong echoed key,
oversized body) is untrustworthy and must be treated as unconfirmed.

No assertions anywhere: `assert` disappears under `python -O`, and a validator
that evaporates in production is worse than none.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum

import httpx

MAX_RESPONSE_BYTES = 1_048_576  # a sane service does not send >1 MiB per job

TERMINAL_SUCCESS = frozenset({"completed"})
IN_PROGRESS = frozenset({"queued", "pending", "accepted", "processing"})
TERMINAL_FAILURE = frozenset({"failed", "rejected", "cancelled"})


class BodyKind(Enum):
    SUCCESS = "success"          # status is a terminal success
    IN_PROGRESS = "in_progress"  # accepted, not finished; poll
    FAILED = "failed"            # terminal business failure
    INVALID = "invalid"          # cannot be trusted at all


@dataclass(frozen=True)
class ParsedBody:
    kind: BodyKind
    reason: str
    status: str | None = None
    service_job_id: str | None = None
    sanitized: dict | None = None  # the ONLY fields we ever persist from a response


def parse_job_body(resp: httpx.Response, expected_key: str) -> ParsedBody:
    """Validate a job response body against the contract, defensively."""
    if len(resp.content) > MAX_RESPONSE_BYTES:
        return ParsedBody(BodyKind.INVALID, f"body_too_large: {len(resp.content)} bytes")
    try:
        body = resp.json()
    except (json.JSONDecodeError, ValueError):
        return ParsedBody(BodyKind.INVALID, "bad_body: unparseable JSON")
    if not isinstance(body, dict):
        return ParsedBody(BodyKind.INVALID, "bad_body: not an object")

    echoed = body.get("idempotency_key")
    if echoed != expected_key:
        # The service is known to hand out duplicate/colliding IDs; a response
        # that does not echo OUR key cannot be attributed to this job.
        return ParsedBody(
            BodyKind.INVALID, f"key_mismatch: expected {expected_key}, got {echoed!r}"
        )

    status = body.get("status")
    if not isinstance(status, str):
        return ParsedBody(BodyKind.INVALID, "bad_body: missing status field")
    status = status.lower()

    service_job_id = body.get("service_job_id")
    if service_job_id is not None and not isinstance(service_job_id, str):
        service_job_id = None
    # Persist only what we understand; a response body can contain anything,
    # including echoed secrets, and the state DB must not become a token store.
    sanitized = {
        "idempotency_key": echoed,
        "service_job_id": service_job_id,
        "status": status,
    }

    if status in TERMINAL_SUCCESS:
        return ParsedBody(BodyKind.SUCCESS, f"status_{status}", status, service_job_id, sanitized)
    if status in IN_PROGRESS:
        return ParsedBody(
            BodyKind.IN_PROGRESS, f"status_{status}: accepted but not finished",
            status, service_job_id, sanitized,
        )
    if status in TERMINAL_FAILURE:
        return ParsedBody(
            BodyKind.FAILED, f"status_{status}: server terminally refused",
            status, service_job_id, sanitized,
        )
    return ParsedBody(BodyKind.INVALID, f"bad_body: unknown status {status!r}")
