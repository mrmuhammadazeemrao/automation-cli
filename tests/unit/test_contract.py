import httpx

from automation_cli.contract import MAX_RESPONSE_BYTES, BodyKind, parse_job_body

KEY = "k-1"


def _resp(body: object, status: int = 200) -> httpx.Response:
    if isinstance(body, (bytes, str)):
        return httpx.Response(status, content=body)
    return httpx.Response(status, json=body)


def test_terminal_success():
    parsed = parse_job_body(_resp({"idempotency_key": KEY, "status": "completed",
                                   "service_job_id": "svc-9"}), KEY)
    assert parsed.kind == BodyKind.SUCCESS
    assert parsed.sanitized == {
        "idempotency_key": KEY, "service_job_id": "svc-9", "status": "completed",
    }


def test_sanitized_never_carries_extra_fields():
    body = {"idempotency_key": KEY, "status": "completed",
            "echo_of_authorization": "Bearer oops-a-secret", "blob": "x" * 1000}
    parsed = parse_job_body(_resp(body), KEY)
    assert "echo_of_authorization" not in parsed.sanitized
    assert "blob" not in parsed.sanitized  # only whitelisted fields are ever persisted


def test_pending_statuses_are_not_success():
    for s in ("queued", "pending", "accepted", "processing"):
        assert parse_job_body(_resp({"idempotency_key": KEY, "status": s}), KEY).kind \
            == BodyKind.IN_PROGRESS


def test_failure_statuses_are_terminal():
    for s in ("failed", "rejected", "cancelled"):
        assert parse_job_body(_resp({"idempotency_key": KEY, "status": s}), KEY).kind \
            == BodyKind.FAILED


def test_missing_status_is_invalid():
    assert parse_job_body(_resp({"idempotency_key": KEY}), KEY).kind == BodyKind.INVALID


def test_unknown_status_is_invalid():
    parsed = parse_job_body(_resp({"idempotency_key": KEY, "status": "sideways"}), KEY)
    assert parsed.kind == BodyKind.INVALID


def test_wrong_key_is_invalid_even_when_status_says_completed():
    parsed = parse_job_body(_resp({"idempotency_key": "other", "status": "completed"}), KEY)
    assert parsed.kind == BodyKind.INVALID


def test_non_object_and_garbage_are_invalid():
    assert parse_job_body(_resp([1, 2, 3]), KEY).kind == BodyKind.INVALID
    assert parse_job_body(_resp(b'{"idempotency'), KEY).kind == BodyKind.INVALID


def test_oversized_body_is_invalid():
    huge = b'{"pad": "' + b"x" * (MAX_RESPONSE_BYTES + 10) + b'"}'
    assert parse_job_body(_resp(huge), KEY).kind == BodyKind.INVALID
