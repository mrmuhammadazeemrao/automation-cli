"""flaky-service — a simulated external job service with unreliable behavior.

Implemented on stdlib ThreadingHTTPServer rather than a web framework because
two of the faults (process-then-drop, mid-body cut) require closing the raw
socket at a precise moment; WSGI/ASGI stacks buffer responses and "repair"
exactly the brokenness this service exists to produce.

Behaviors (seeded RNG, or forced per-request via the `X-Chaos` header /
a `_chaos` field in the payload — both are documented test hooks):

  500      -> error response, job NOT processed
  429      -> Retry-After response, job NOT processed
  timeout  -> job PROCESSED, then the response is delayed past any sane client
              read timeout (makes client-side timeouts genuinely ambiguous)
  drop     -> job PROCESSED, socket closed before a single response byte
              (the brief's "processed requests without responses")
  cut      -> job PROCESSED, response cut mid-body (tests clients that trust
              a 200 status line with an unparseable body)
  pending  -> job PROCESSED, but the response says 202 {"status": "queued"}
              (tests clients that treat any 2xx as success)
  fail     -> job terminally REJECTED by the business layer: 200 with
              {"status": "failed"} (also not a success)
  400      -> permanent rejection, job NOT processed
  none     -> normal 200 {"status": "completed"}

Idempotency contract (mirrors real payment/broker APIs):
  POST /jobs with an Idempotency-Key the service has already seen is NEVER
  re-executed; the originally cached response is replayed byte-for-byte with
  `X-Idempotent-Replay: true`. The replay check and the execution are ONE
  atomic decision under the ledger lock.

The ledger (executions per key) is the independent ground truth that makes the
client's "no duplicate submissions" claim falsifiable. With --ledger PATH it
persists across restarts, and /healthz reports a stable `instance` id; without
it the ledger is memory-only and every boot gets a fresh instance id, which a
correct client must treat as "your 404s prove nothing now".

Server-assigned `service_job_id`s are drawn from a deliberately tiny ID space,
so they collide across jobs (the brief's "duplicate request IDs"). A correct
client must never use them as identity.

Optional hardening knobs used by tests and demos:
  --signing-key K   require HMAC-SHA256 request signatures (X-Timestamp,
                    X-Signature over ts\\nmethod\\npath\\nkey\\n + body)
  --tls-cert/--tls-key   serve HTTPS
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import random
import socket
import ssl
import struct
import sys
import threading
import time
import uuid
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DEFAULT_PORT = 8347  # unusual on purpose: fewer first-run port collisions

FAULTS = ("500", "429", "timeout", "drop", "cut", "pending", "fail", "400", "none")
PROCESSING_FAULTS = frozenset({"timeout", "drop", "cut", "pending", "none"})
SIGNATURE_SKEW_S = 300


def _log(event: str, **fields) -> None:
    line = {"ts": datetime.now(UTC).isoformat(timespec="milliseconds"), "event": event, **fields}
    print(json.dumps(line), file=sys.stderr, flush=True)


def _payload_fingerprint(payload: dict) -> str:
    """Same canonicalization as the client store, so verify can compare."""
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


class FlakyService(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, cfg: argparse.Namespace):
        super().__init__(addr, Handler)
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.lock = threading.Lock()
        # key -> {payload_hash, result, response_bytes, process_count, first_seen}
        self.ledger: dict[str, dict] = {}
        self.chaos_seen: dict[str, int] = {}  # per-key POST count, for scripted chaos plans
        self.stats = {"requests": 0, "replays": 0, "gets": 0, "faults": dict.fromkeys(FAULTS, 0)}
        self.epoch = str(uuid.uuid4())
        if cfg.ledger:
            self._load_ledger()
        if cfg.tls_cert:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(cfg.tls_cert, cfg.tls_key)
            self.socket = ctx.wrap_socket(self.socket, server_side=True)

    # -- persistence -------------------------------------------------------------

    def _load_ledger(self) -> None:
        try:
            with open(self.cfg.ledger, encoding="utf-8") as f:
                data = json.load(f)
        except FileNotFoundError:
            return
        except (json.JSONDecodeError, OSError) as e:
            _log("ledger_load_failed", error=str(e))
            return
        self.epoch = data.get("epoch", self.epoch)
        if isinstance(data.get("stats"), dict):
            self.stats.update(data["stats"])
            self.stats["faults"] = {**dict.fromkeys(FAULTS, 0), **data["stats"].get("faults", {})}
        for key, entry in data.get("jobs", {}).items():
            entry["response_bytes"] = json.dumps(entry["result"]).encode()
            self.ledger[key] = entry
        _log("ledger_loaded", keys=len(self.ledger), epoch=self.epoch)

    def _save_ledger_locked(self) -> None:
        """Caller holds self.lock. Atomic write: tmp file then rename."""
        if not self.cfg.ledger:
            return
        data = {
            "epoch": self.epoch,
            "stats": self.stats,  # POST/replay counters survive restarts with the ledger
            "jobs": {
                k: {f: v[f] for f in ("payload_hash", "result", "process_count", "first_seen")}
                for k, v in self.ledger.items()
            },
        }
        tmp = f"{self.cfg.ledger}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, self.cfg.ledger)

    # -- core --------------------------------------------------------------------

    def _pick_fault_locked(self) -> str:
        """Caller must hold self.lock (threading.Lock is not reentrant)."""
        r = self.rng.random()
        for name, p in (
            ("500", self.cfg.p_500),
            ("429", self.cfg.p_429),
            ("timeout", self.cfg.p_timeout),
            ("drop", self.cfg.p_drop),
            ("cut", self.cfg.p_cut),
            ("pending", self.cfg.p_pending),
            ("fail", self.cfg.p_fail),
        ):
            if r < p:
                return name
            r -= p
        return "none"

    def _execute_locked(self, key: str, payload: dict, *, business_failure: bool) -> dict:
        """The (simulated) side effect. Exactly-once per key is enforced HERE,
        the way a real broker enforces it. Caller must hold self.lock — the
        replay check and the execute must be one atomic decision, or two
        concurrent POSTs with the same key could both execute and falsify the
        ledger this whole repo uses as ground truth."""
        entry = self.ledger.get(key)
        if entry is None:
            service_job_id = f"svc-{self.rng.randint(1000, 1019)}"  # tiny space -> collisions
            status = "failed" if business_failure else "completed"
            result = {
                "idempotency_key": key,
                "service_job_id": service_job_id,
                "status": status,
                "result": {
                    "accepted": not business_failure,
                    "echo": {k: v for k, v in payload.items() if k != "_chaos"},
                },
            }
            entry = {
                "payload_hash": _payload_fingerprint(payload),
                "result": result,
                "response_bytes": json.dumps(result).encode(),
                # a business failure is a decision, not an execution
                "process_count": 0 if business_failure else 1,
                "first_seen": datetime.now(UTC).isoformat(timespec="milliseconds"),
            }
            self.ledger[key] = entry
            self._save_ledger_locked()
        else:
            entry["process_count"] += 1  # a duplicate execution — must never happen
            self._save_ledger_locked()
        return entry


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 30  # a stalled client must not pin a handler thread forever
    server: FlakyService

    MAX_BODY = 1_048_576  # trust no Content-Length further than 1 MiB

    # -- plumbing ---------------------------------------------------------------

    def log_message(self, fmt, *args):  # silence the default access log; we emit JSON lines
        pass

    def _send_json(self, status: int, obj: dict, extra_headers: dict | None = None) -> None:
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _abort_connection(self) -> None:
        """Close the socket with an RST — an *unexpected disconnect*, not a tidy EOF."""
        try:
            self.wfile.flush()
        except OSError:
            pass
        try:
            self.connection.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
        except OSError:
            pass
        self.close_connection = True
        try:
            self.connection.close()
        except OSError:
            pass

    def _signature_ok(self, method: str, path: str, idem_key: str, body: bytes) -> bool:
        key = self.server.cfg.signing_key
        if not key:
            return True
        ts = self.headers.get("X-Timestamp", "")
        sig = self.headers.get("X-Signature", "")
        try:
            skew = abs(time.time() - int(ts))
        except ValueError:
            return False
        if skew > SIGNATURE_SKEW_S:
            return False
        message = f"{ts}\n{method}\n{path}\n{idem_key}\n".encode() + body
        expected = hmac.new(key.encode(), message, hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected, sig)

    # -- routes -------------------------------------------------------------------

    def do_GET(self):
        if self.path == "/healthz":
            self._send_json(
                200,
                {
                    "ok": True,
                    "instance": self.server.epoch,
                    "persistent_ledger": bool(self.server.cfg.ledger),
                },
            )
            return
        if self.path.startswith("/jobs/"):
            self._get_job(self.path[len("/jobs/"):])
            return
        if self.path == "/admin/ledger":
            self._admin_ledger()
            return
        if self.path == "/admin/stats":
            with self.server.lock:
                self._send_json(200, self.server.stats)
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        if self.path == "/jobs":
            self._post_job()
            return
        if self.path == "/admin/reset":
            with self.server.lock:
                self.server.ledger.clear()
                self.server.chaos_seen.clear()
                self.server.stats = {
                    "requests": 0, "replays": 0, "gets": 0, "faults": dict.fromkeys(FAULTS, 0),
                }
                self.server._save_ledger_locked()
            self._send_json(200, {"ok": True})
            return
        self._send_json(404, {"error": "not_found"})

    # -- the interesting parts ------------------------------------------------------

    def _post_job(self):
        cfg = self.server.cfg
        if cfg.latency_ms:
            time.sleep(cfg.latency_ms / 1000.0)

        key = self.headers.get("Idempotency-Key")
        if not key:
            self._send_json(400, {"error": "missing_idempotency_key"})
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            self._send_json(400, {"error": "bad_content_length"})
            return
        if not 0 <= length <= self.MAX_BODY:
            self._send_json(413, {"error": "body_too_large"})
            return
        try:
            raw = self.rfile.read(length)
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise ValueError
        except (ValueError, OSError):
            self._send_json(400, {"error": "invalid_json"})
            return
        if not self._signature_ok("POST", "/jobs", key, raw):
            self._send_json(401, {"error": "bad_signature"})
            return

        # ONE lock section decides everything: replay-or-execute must be
        # atomic (a check-then-act gap would let two concurrent POSTs with the
        # same key both execute), and fault selection rides along.
        # Replays bypass fault injection — a simulator simplification so retry
        # convergence is quick to observe; a real network could fault here too.
        with self.server.lock:
            self.server.stats["requests"] += 1
            entry = self.server.ledger.get(key)
            if entry is not None:
                fault = "replay"
                self.server.stats["replays"] += 1
            else:
                # Scripted chaos plans are the deterministic test hook: a
                # comma-separated plan ("500,none") is consumed one step per
                # attempt on the same key; the last step repeats. No plan ->
                # the seeded RNG decides.
                plan = self.headers.get("X-Chaos") or payload.get("_chaos")
                if plan is not None:
                    idx = self.server.chaos_seen.get(key, 0)
                    self.server.chaos_seen[key] = idx + 1
                    steps = [s.strip() for s in str(plan).split(",")]
                    fault = steps[min(idx, len(steps) - 1)]
                else:
                    fault = self.server._pick_fault_locked()
                if fault not in FAULTS:
                    fault = "none"
                self.server.stats["faults"][fault] += 1
                if fault in PROCESSING_FAULTS or fault == "fail":
                    # These faults PROCESS (or terminally decide) the job
                    # first — that is the point.
                    entry = self.server._execute_locked(
                        key, payload, business_failure=(fault == "fail")
                    )

        _log("request", method="POST", path="/jobs", key=key, fault=fault)

        # All I/O happens outside the lock.
        if fault == "replay":
            body = entry["response_bytes"]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Idempotent-Replay", "true")
            self.end_headers()
            self.wfile.write(body)
            return
        if fault == "500":
            self._send_json(500, {"error": "internal_error", "idempotency_key": key})
            return
        if fault == "429":
            self._send_json(
                429,
                {"error": "rate_limited", "idempotency_key": key},
                extra_headers={"Retry-After": str(cfg.retry_after)},
            )
            return
        if fault == "400":
            self._send_json(400, {"error": "validation_rejected", "idempotency_key": key})
            return
        if fault == "pending":
            # Executed, but the caller is told "still working on it".
            self._send_json(
                202,
                {
                    "idempotency_key": key,
                    "service_job_id": entry["result"]["service_job_id"],
                    "status": "queued",
                },
            )
            return
        if fault == "fail":
            self._send_json(200, entry["result"])  # 200 + status:"failed" in the body
            return

        if fault == "timeout":
            time.sleep(cfg.hang_seconds)  # client's read timeout fires long before this
            try:
                body = entry["response_bytes"]
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                pass  # client is long gone
            return
        if fault == "drop":
            self._abort_connection()  # processed, and not one response byte
            return
        if fault == "cut":
            body = entry["response_bytes"]
            try:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body[: max(1, len(body) // 3)])  # 200 + garbage body
            except OSError:
                pass
            self._abort_connection()
            return

        body = entry["response_bytes"]
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _get_job(self, key: str):
        """Reconciliation endpoint: the client's way out of UNKNOWN. Kept
        reliable — the README documents the assumption that a real service
        exposes a queryable status endpoint (without one, UNKNOWN can only be
        resolved by a human, which is exactly what exit code 4 signals)."""
        if not self._signature_ok("GET", f"/jobs/{key}", key, b""):
            self._send_json(401, {"error": "bad_signature"})
            return
        if self.server.cfg.disable_get:
            self._send_json(503, {"error": "status_endpoint_disabled"})
            return
        with self.server.lock:
            self.server.stats["gets"] += 1
            entry = self.server.ledger.get(key)
        _log("request", method="GET", path=f"/jobs/{key}", found=entry is not None)
        if entry is None:
            self._send_json(404, {"error": "not_found", "idempotency_key": key})
            return
        self._send_json(200, entry["result"])

    def _admin_ledger(self):
        with self.server.lock:
            jobs = {
                k: {
                    "process_count": v["process_count"],
                    "status": v["result"]["status"],
                    "service_job_id": v["result"]["service_job_id"],
                    "payload_hash": v["payload_hash"],
                    "first_seen": v["first_seen"],
                }
                for k, v in self.server.ledger.items()
            }
            total_execs = sum(v["process_count"] for v in self.server.ledger.values())
            duplicates = sum(
                max(0, v["process_count"] - 1) for v in self.server.ledger.values()
            )
        self._send_json(
            200,
            {
                "instance": self.server.epoch,
                "total_keys": len(jobs),
                "total_executions": total_execs,
                "duplicate_executions": duplicates,
                "completed_keys": sum(1 for j in jobs.values() if j["status"] == "completed"),
                "failed_keys": sum(1 for j in jobs.values() if j["status"] == "failed"),
                "jobs": jobs,
            },
        )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="flaky-service",
        description="Simulated unreliable job service (see module docstring for fault semantics).",
    )
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--seed", type=int, default=None,
                   help="seed the fault RNG for reproducible runs")
    p.add_argument("--p-500", type=float, default=0.15, dest="p_500")
    p.add_argument("--p-429", type=float, default=0.10, dest="p_429")
    p.add_argument("--p-timeout", type=float, default=0.05, dest="p_timeout")
    p.add_argument("--p-drop", type=float, default=0.10, dest="p_drop")
    p.add_argument("--p-cut", type=float, default=0.05, dest="p_cut")
    p.add_argument("--p-pending", type=float, default=0.0, dest="p_pending")
    p.add_argument("--p-fail", type=float, default=0.0, dest="p_fail")
    p.add_argument("--retry-after", type=int, default=2, help="Retry-After seconds sent with 429s")
    p.add_argument("--hang-seconds", type=float, default=15.0,
                   help="delay used by the timeout fault")
    p.add_argument("--latency-ms", type=int, default=0, help="fixed processing latency per POST")
    p.add_argument("--ledger", default=None,
                   help="persist the idempotency ledger to this JSON file (survives restarts)")
    p.add_argument("--signing-key", default=None,
                   help="require HMAC-SHA256 request signatures with this shared key")
    p.add_argument("--tls-cert", default=None, help="serve HTTPS with this certificate")
    p.add_argument("--tls-key", default=None, help="private key for --tls-cert")
    p.add_argument("--disable-get", action="store_true",
                   help="test hook: make GET /jobs/{key} return 503 (reconciliation impossible)")
    return p


def main(argv: list[str] | None = None) -> int:
    cfg = build_parser().parse_args(argv)
    try:
        server = FlakyService((cfg.host, cfg.port), cfg)
    except OSError as e:
        print(
            f"flaky-service: cannot bind {cfg.host}:{cfg.port} ({e.strerror}). "
            f"Is another instance running? Try --port <other>.",
            file=sys.stderr,
        )
        return 1
    _log(
        "startup",
        host=cfg.host,
        port=server.server_address[1],
        seed=cfg.seed,
        instance=server.epoch,
        persistent_ledger=bool(cfg.ledger),
        p_500=cfg.p_500, p_429=cfg.p_429, p_timeout=cfg.p_timeout,
        p_drop=cfg.p_drop, p_cut=cfg.p_cut, p_pending=cfg.p_pending, p_fail=cfg.p_fail,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
