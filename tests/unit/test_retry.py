import random

import httpx
import pytest

from automation_cli.retry import (
    Class,
    RetryPolicy,
    classify_exception,
    classify_response,
    parse_retry_after,
)

KEY = "key-123"


def _resp(status: int, body: object = None, headers: dict | None = None) -> httpx.Response:
    if isinstance(body, (dict, list)):
        return httpx.Response(status, json=body, headers=headers)
    return httpx.Response(status, content=body or b"", headers=headers)


def _ok_body(status_field: str = "completed", key: str = KEY) -> dict:
    return {"idempotency_key": key, "service_job_id": "svc-1", "status": status_field}


# ---- responses ------------------------------------------------------------------


def test_confirmed_success_requires_contract_valid_body():
    v = classify_response(_resp(200, _ok_body()), KEY)
    assert v.klass == Class.SUCCESS
    assert v.parsed.sanitized["status"] == "completed"


@pytest.mark.parametrize("status_field", ["queued", "pending", "accepted", "processing"])
def test_2xx_with_in_progress_status_is_pending_not_success(status_field):
    v = classify_response(_resp(202, _ok_body(status_field)), KEY)
    assert v.klass == Class.PENDING


@pytest.mark.parametrize("status_field", ["failed", "rejected", "cancelled"])
def test_2xx_with_terminal_failure_status_is_permanent_not_success(status_field):
    v = classify_response(_resp(200, _ok_body(status_field)), KEY)
    assert v.klass == Class.PERMANENT


def test_2xx_without_status_field_is_ambiguous():
    v = classify_response(_resp(200, {"idempotency_key": KEY}), KEY)
    assert v.klass == Class.AMBIGUOUS


def test_2xx_with_garbage_body_is_ambiguous():
    v = classify_response(_resp(200, b'{"idempotency_key": "key-1'), KEY)  # cut mid-body
    assert v.klass == Class.AMBIGUOUS


def test_2xx_with_wrong_echoed_key_is_ambiguous():
    v = classify_response(_resp(200, _ok_body(key="someone-elses-key")), KEY)
    assert v.klass == Class.AMBIGUOUS


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_5xx_is_retryable(status):
    assert classify_response(_resp(status), KEY).klass == Class.RETRYABLE


def test_429_is_retryable_flow_control_with_retry_after():
    v = classify_response(_resp(429, headers={"Retry-After": "7"}), KEY)
    assert v.klass == Class.RETRYABLE
    assert v.rate_limited
    assert v.retry_after == 7.0


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
def test_4xx_is_permanent(status):
    assert classify_response(_resp(status), KEY).klass == Class.PERMANENT


def test_409_is_ambiguous_reconcile_to_adopt():
    assert classify_response(_resp(409), KEY).klass == Class.AMBIGUOUS


def test_unrecognized_status_defaults_to_ambiguous():
    assert classify_response(_resp(301), KEY).klass == Class.AMBIGUOUS


# ---- Retry-After parsing (hostile inputs included) -----------------------------------


def test_retry_after_seconds():
    assert parse_retry_after("7") == 7.0


def test_retry_after_http_date():
    from datetime import UTC, datetime, timedelta
    from email.utils import format_datetime

    due = datetime.now(UTC) + timedelta(seconds=30)
    parsed = parse_retry_after(format_datetime(due, usegmt=True))
    assert 25 <= parsed <= 31


def test_retry_after_overflow_is_ignored():
    assert parse_retry_after("1e309") is None  # float('1e309') is inf; must not stall forever


def test_retry_after_is_capped():
    assert parse_retry_after("999999") == 3600.0


def test_retry_after_negative_and_garbage():
    assert parse_retry_after("-5") == 0.0
    assert parse_retry_after("soon") is None
    assert parse_retry_after(None) is None


# ---- exceptions -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (httpx.ConnectError("boom"), Class.RETRYABLE),      # never sent -> safe
        (httpx.ConnectTimeout("boom"), Class.RETRYABLE),
        (httpx.ReadTimeout("boom"), Class.AMBIGUOUS),       # sent, no answer -> two generals
        (httpx.RemoteProtocolError("boom"), Class.AMBIGUOUS),
        (httpx.ReadError("boom"), Class.AMBIGUOUS),
        (RuntimeError("surprise"), Class.AMBIGUOUS),        # unknown error: safest is NOT retry
    ],
)
def test_exception_classification(exc, expected):
    assert classify_exception(exc).klass == expected


# ---- backoff and budgets ----------------------------------------------------------------


def test_backoff_full_jitter_stays_within_ceiling():
    policy = RetryPolicy(backoff_base=0.5, backoff_cap=30.0)
    rng = random.Random(1234)
    for attempt in range(1, 12):
        ceiling = min(30.0, 0.5 * 2 ** (attempt - 1))
        for _ in range(50):
            d = policy.backoff_delay(attempt, rng)
            assert 0.0 <= d <= ceiling


def test_backoff_ceiling_caps():
    policy = RetryPolicy(backoff_base=1.0, backoff_cap=4.0)
    rng = random.Random(99)
    assert all(policy.backoff_delay(10, rng) <= 4.0 for _ in range(200))


def test_attempt_budget():
    policy = RetryPolicy(max_attempts=5)
    assert not policy.attempts_exhausted(4)
    assert policy.attempts_exhausted(5)


def test_time_budgets_exclude_and_include_pauses():
    policy = RetryPolicy(max_elapsed=120.0, max_wall=600.0)
    assert not policy.out_of_time(119.0, 599.0)
    assert policy.out_of_time(120.0, 300.0)  # failure-handling time ran out
    assert policy.out_of_time(10.0, 600.0)   # hard wall incl. rate pauses ran out
