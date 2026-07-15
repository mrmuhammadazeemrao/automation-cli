"""Structured JSON logging with secret redaction.

Contract: logs are JSON lines on STDERR; stdout is reserved for results.
That separation is what makes `automation-cli submit ... | jq .summary` work
while the log stream is still human-greppable.

Redaction: the API token must never appear in any log line at any verbosity.
Two layers: (1) the literal token value is substring-replaced in the rendered
line (catches it even inside quoted headers or URLs), and (2) fields with
secret-looking names are masked. A logging misconfiguration should fail
toward silence, not toward disclosure.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime

REDACTED = "[REDACTED]"
_SECRET_FIELD_MARKERS = ("token", "secret", "password", "authorization", "api_key", "apikey")

_logger = logging.getLogger("automation_cli")
# Module-level so redact() can be used by ANY output path (plain prints, DB
# writes), not just lines routed through the formatter. Substring redaction
# applies to every secret of 2+ characters; a 1-character secret cannot be
# substring-replaced without shredding the output, so setup() refuses to
# treat it as usable and warns instead (field-name masking still applies).
_MIN_REDACTABLE_LEN = 2
_secret_values: list[str] = []


def redact(text: str) -> str:
    """Scrub every registered secret from arbitrary text. Use this on any
    string that leaves the process outside the JSON log stream."""
    for secret in _secret_values:
        text = text.replace(secret, REDACTED)
    return text


class JsonFormatter(logging.Formatter):
    def __init__(self, secret_values: list[str], static_fields: dict | None = None):
        super().__init__()
        self._secrets = [s for s in secret_values if s and len(s) >= _MIN_REDACTABLE_LEN]
        self._static = static_fields or {}

    def format(self, record: logging.LogRecord) -> str:
        payload: dict = {
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname.lower(),
            "event": record.getMessage(),
            **self._static,
        }
        extra = getattr(record, "fields", None)
        if extra:
            for key, value in extra.items():
                if any(marker in key.lower() for marker in _SECRET_FIELD_MARKERS):
                    payload[key] = REDACTED
                else:
                    payload[key] = value
        line = json.dumps(payload, default=str)
        for secret in self._secrets:
            # Both the raw form and the JSON-escaped form: a secret containing
            # '"', '\' or non-ASCII is escaped by json.dumps and would slip
            # past a raw-only substring replace.
            line = line.replace(secret, REDACTED)
            escaped = json.dumps(secret)[1:-1]
            if escaped != secret:
                line = line.replace(escaped, REDACTED)
        return line


def setup(
    verbosity: int, secret_values: list[str], static_fields: dict | None = None
) -> logging.Logger:
    """verbosity: -1 quiet (warnings+), 0 default (info+), 1 verbose (debug+)."""
    global _secret_values
    _secret_values = [s for s in secret_values if s and len(s) >= _MIN_REDACTABLE_LEN]
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter(secret_values, static_fields))
    for s in secret_values:
        if s and len(s) < _MIN_REDACTABLE_LEN:
            # Can't substring-redact a 1-char token without destroying the log;
            # say so loudly rather than silently protecting nothing.
            print(
                json.dumps({"level": "warning", "event": "secret_too_short_to_redact"}),
                file=sys.stderr,
            )
    _logger.handlers.clear()
    _logger.addHandler(handler)
    _logger.setLevel(
        logging.WARNING if verbosity < 0 else logging.INFO if verbosity == 0 else logging.DEBUG
    )
    _logger.propagate = False
    return _logger


def log(level: int, event: str, **fields) -> None:
    _logger.log(level, event, extra={"fields": fields})


def info(event: str, **fields) -> None:
    log(logging.INFO, event, **fields)


def debug(event: str, **fields) -> None:
    log(logging.DEBUG, event, **fields)


def warning(event: str, **fields) -> None:
    log(logging.WARNING, event, **fields)


def error(event: str, **fields) -> None:
    log(logging.ERROR, event, **fields)
