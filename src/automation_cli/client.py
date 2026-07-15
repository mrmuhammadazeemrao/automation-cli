"""HTTP client for the job service.

Timeouts are split by phase because the retry classification depends on WHICH
phase failed: a connect timeout means the request never left (safe to retry),
a read timeout means it may have been processed (UNKNOWN). One blanket
timeout would erase the distinction this whole tool is built on.

Secrets come from the environment only, never flags (visible in `ps` and
shell history) and never config files (a file at rest can leak):

  AUTOMATION_API_TOKEN    bearer token, sent as Authorization
  AUTOMATION_SIGNING_KEY  optional HMAC-SHA256 request signing key; when set,
                          every request carries X-Timestamp and X-Signature
                          over (timestamp, method, path, idempotency key, body)

Transport policy is enforced by the CLI layer: non-HTTPS base URLs are
rejected unless the host is loopback (or --allow-http is passed explicitly),
because a bearer token on plain HTTP is a bearer token for everyone.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import time
from dataclasses import dataclass

import httpx

TOKEN_ENV_VAR = "AUTOMATION_API_TOKEN"
SIGNING_KEY_ENV_VAR = "AUTOMATION_SIGNING_KEY"


@dataclass(frozen=True)
class Timeouts:
    connect: float = 3.0
    read: float = 10.0
    write: float = 5.0


class ServiceClient:
    def __init__(
        self,
        base_url: str,
        timeouts: Timeouts,
        *,
        ca_bundle: str | None = None,
        client_cert: str | None = None,
        client_key: str | None = None,
    ):
        headers = {"User-Agent": "automation-cli/0.1"}
        token = os.environ.get(TOKEN_ENV_VAR)
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._signing_key = os.environ.get(SIGNING_KEY_ENV_VAR, "")
        cert = None
        if client_cert:
            cert = (client_cert, client_key) if client_key else client_cert
        self._http = httpx.Client(
            base_url=base_url,
            headers=headers,
            verify=ca_bundle if ca_bundle else True,
            cert=cert,
            timeout=httpx.Timeout(
                connect=timeouts.connect, read=timeouts.read, write=timeouts.write, pool=5.0
            ),
        )

    def _signature_headers(self, method: str, path: str, idem_key: str, body: bytes) -> dict:
        if not self._signing_key:
            return {}
        ts = str(int(time.time()))
        message = f"{ts}\n{method}\n{path}\n{idem_key}\n".encode() + body
        sig = hmac.new(self._signing_key.encode(), message, hashlib.sha256).hexdigest()
        return {"X-Timestamp": ts, "X-Signature": sig}

    def preflight(self) -> dict | None:
        """Cheap connectivity + identity check. Returns the health document
        ({"ok": ..., "instance": ..., "persistent_ledger": ...}) or None when
        the service is unreachable, so a down service fails the run in
        milliseconds with jobs still safely PENDING."""
        try:
            resp = self._http.get("/healthz", timeout=2.0)
            if resp.status_code != 200:
                return None
            body = resp.json()
            return body if isinstance(body, dict) else None
        except (httpx.HTTPError, ValueError):
            return None

    def submit(self, idempotency_key: str, payload_json: str) -> httpx.Response:
        """POST one job. May raise httpx exceptions — the caller classifies them;
        this layer deliberately contains zero retry logic."""
        body = payload_json.encode()
        return self._http.post(
            "/jobs",
            content=body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": idempotency_key,
                **self._signature_headers("POST", "/jobs", idempotency_key, body),
            },
        )

    def get_job(self, idempotency_key: str) -> httpx.Response:
        """Reconciliation probe: read-only, safe to call any number of times."""
        path = f"/jobs/{idempotency_key}"
        return self._http.get(
            path, headers=self._signature_headers("GET", path, idempotency_key, b"")
        )

    def admin_ledger(self) -> httpx.Response:
        """AUDIT ONLY (`verify` subcommand and tests). The submission and
        reconciliation paths never read the server's ledger — the client must
        work against services that offer no such endpoint."""
        return self._http.get("/admin/ledger")

    def admin_stats(self) -> httpx.Response:
        """AUDIT ONLY: request/replay/fault counters for verify's report."""
        return self._http.get("/admin/stats")

    def close(self) -> None:
        self._http.close()
