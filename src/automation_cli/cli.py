"""automation-cli entry point.

Output contract:
  stdout — results only. JSON when piped or with --json; a human table on a TTY.
  stderr — structured JSON-lines logs (operational errors included).
So `automation-cli submit --file jobs.jsonl | jq .summary` always works, and
the logs remain parseable around it. The only plain-text stderr comes from
argparse itself (usage errors, exit 2), which is the platform convention.

Exit codes (also shown in --help):
  0  every job SUCCEEDED
  1  internal error, service unreachable at preflight, or run lock held
  2  usage/config error
  3  at least one job FAILED_PERMANENT (or was rejected before sending)
  4  at least one job still UNKNOWN after reconciliation — needs an operator
  5  at least one job still non-terminal (in progress, held elsewhere, or out
     of time) — not done is not success
  130  interrupted; state is committed, `automation-cli resume` continues

Precedence: 4 > 3 > 5 > 0. Not knowing whether an order executed is worse
than knowing it failed; and "still in progress somewhere" is never success.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import sys
import threading
import uuid
from pathlib import Path

import httpx

from . import __version__, jsonlog
from .backends import is_postgres, make_run_lock, open_store
from .client import SIGNING_KEY_ENV_VAR, TOKEN_ENV_VAR, ServiceClient, Timeouts
from .exit_codes import ExitCode, for_states
from .ratelimit import PauseGate, TokenBucket
from .reconcile import Trust404, resolve_all_unknowns
from .retry import RetryPolicy
from .runlock import RunLockHeld
from .state import TERMINAL_STATES, JobState
from .worker import run_jobs

DEFAULT_BASE_URL = "http://127.0.0.1:8347"
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")

_EXIT_CODE_EPILOG = """\
exit codes:
  0    every job SUCCEEDED
  1    internal error, service unreachable at preflight, or run lock held
  2    usage/config error
  3    at least one job FAILED_PERMANENT (or rejected by validation)
  4    at least one job UNKNOWN after reconciliation (operator attention)
  5    at least one job still non-terminal (run `status`, then `resume`)
  130  interrupted (SIGINT/SIGTERM); run `automation-cli resume`

precedence: 4 > 3 > 5 > 0
"""


def default_db_path() -> str:
    """A stable per-user location, so deduplication does not silently depend
    on which directory the operator happened to be standing in."""
    if os.environ.get("AUTOMATION_DB"):
        return os.environ["AUTOMATION_DB"]
    state_home = os.environ.get("XDG_STATE_HOME", os.path.expanduser("~/.local/state"))
    return str(Path(state_home) / "automation-cli" / "state.db")


# --------------------------------------------------------------------------- parsing


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="automation-cli",
        description="Submit jobs to an unreliable service with effectively-once semantics.",
        epilog=_EXIT_CODE_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--version", action="version", version=f"automation-cli {__version__}")
    p.add_argument(
        "--db",
        default=default_db_path(),
        help="SQLite state file (env: AUTOMATION_DB) [default: %(default)s]",
    )
    p.add_argument(
        "--base-url",
        default=os.environ.get("AUTOMATION_BASE_URL", DEFAULT_BASE_URL),
        help="service base URL (env: AUTOMATION_BASE_URL) [default: %(default)s]",
    )
    p.add_argument("--allow-http", action="store_true",
                   help="permit plain http to non-loopback hosts (NOT recommended)")
    p.add_argument("--ca-bundle", default=None, help="CA bundle for HTTPS verification")
    p.add_argument("--client-cert", default=None, help="client certificate for mTLS")
    p.add_argument("--client-key", default=None, help="private key for --client-cert")
    p.add_argument("--json", action="store_true", help="force JSON output on stdout even on a TTY")
    verb = p.add_mutually_exclusive_group()
    verb.add_argument("-v", "--verbose", action="store_true", help="debug-level logs")
    verb.add_argument("-q", "--quiet", action="store_true", help="warnings and errors only")

    # The same global flags, accepted AFTER the subcommand too, so both
    # `automation-cli --json status` and `automation-cli status --json` work.
    # default=SUPPRESS means an unspecified flag here does not clobber the
    # value the main parser already set (argparse's subparser-default trap).
    global_opts = argparse.ArgumentParser(add_help=False)
    for args_, kwargs_ in (
        (("--db",), {}),
        (("--base-url",), {}),
        (("--allow-http",), {"action": "store_true"}),
        (("--ca-bundle",), {}),
        (("--client-cert",), {}),
        (("--client-key",), {}),
        (("--json",), {"action": "store_true"}),
        (("-v", "--verbose"), {"action": "store_true"}),
        (("-q", "--quiet"), {"action": "store_true"}),
    ):
        global_opts.add_argument(
            *args_, default=argparse.SUPPRESS, help=argparse.SUPPRESS, **kwargs_
        )

    sub = p.add_subparsers(dest="command", required=True)

    tuning = argparse.ArgumentParser(add_help=False)
    for flag, kwargs in {
        "--concurrency": dict(type=int, default=4, help="worker threads"),
        "--rps": dict(type=float, default=5.0, help="client-side request rate cap"),
        "--max-attempts": dict(type=int, default=5, help="failure budget per job"),
        "--max-elapsed": dict(type=float, default=120.0,
                              help="per-job failure-handling time budget, seconds"),
        "--max-wall": dict(type=float, default=600.0,
                           help="hard per-job ceiling incl. rate-limit pauses, seconds"),
        "--backoff-base": dict(type=float, default=0.5, help="backoff base, seconds"),
        "--backoff-cap": dict(type=float, default=30.0, help="backoff ceiling, seconds"),
        "--connect-timeout": dict(type=float, default=3.0, help="connect timeout, seconds"),
        "--read-timeout": dict(type=float, default=10.0, help="read timeout, seconds"),
    }.items():
        kwargs["help"] += " [default: %(default)s]"
        tuning.add_argument(flag, **kwargs)

    trust = argparse.ArgumentParser(add_help=False)
    trust.add_argument(
        "--accept-404", action="store_true",
        help="operator override: trust 404s from a server whose identity changed "
             "(a restarted memory-only server), authorizing same-key resubmission",
    )

    sp = sub.add_parser("submit", parents=[tuning, global_opts],
                        help="submit jobs from a JSONL file")
    sp.add_argument("--file", required=True, help="JSONL file of jobs; '-' reads stdin")

    st = sub.add_parser("status", parents=[global_opts],
                        help="show job states; with REF, the full attempt timeline")
    st.add_argument("ref", nargs="?", metavar="REF",
                    help="client_order_id, idempotency key, or job id")

    sub.add_parser(
        "resume", parents=[tuning, trust, global_opts],
        help="continue after a crash/interrupt: sweep stale work, reconcile, re-drive",
    )
    sub.add_parser(
        "reconcile", parents=[trust, global_opts],
        help="resolve UNKNOWN jobs via GET /jobs/{key} (read-only, idempotent)",
    )
    ex = sub.add_parser("export", parents=[global_opts],
                        help="write jobs as JSONL (dead-letter feed by default)")
    ex.add_argument("--state", action="append", default=None, metavar="STATE",
                    help="job state(s) to export [default: FAILED_PERMANENT]")
    ex.add_argument("--output", default="-", help="output path, '-' for stdout [default: -]")
    sub.add_parser(
        "verify", parents=[global_opts],
        help="AUDIT: cross-check local state against the simulator's ground-truth ledger",
    )
    return p


def _validate_config(parser: argparse.ArgumentParser, args) -> None:
    """Bad configuration is a usage error (exit 2), caught before any DB write
    or network byte — not an 'internal error' halfway through a run."""
    problems = []
    try:
        url = httpx.URL(args.base_url)
        if url.scheme == "http" and url.host not in LOOPBACK_HOSTS and not args.allow_http:
            problems.append(
                f"plain http to non-loopback host {url.host!r} would expose the bearer "
                "token; use https, or pass --allow-http if you really mean it"
            )
        elif url.scheme not in ("http", "https"):
            problems.append(f"unsupported URL scheme {url.scheme!r}")
    except Exception:
        problems.append(f"invalid --base-url {args.base_url!r}")
    if bool(args.client_cert) != bool(args.client_key):
        problems.append("--client-cert and --client-key must be given together")
    # A SQLite --db that points at a directory is a config mistake the user made,
    # not an internal error: catch it here (exit 2) before opening anything.
    if not is_postgres(args.db) and os.path.isdir(args.db):
        problems.append(f"--db {args.db!r} is a directory; give a file path")
    # Reject a missing jobs file up front (exit 2) so no state DB or lock is
    # created for a run that cannot proceed.
    if getattr(args, "command", None) == "submit" and args.file != "-":
        if not os.path.exists(args.file):
            problems.append(f"--file {args.file!r}: no such file")
        elif os.path.isdir(args.file):
            problems.append(f"--file {args.file!r} is a directory")
    if hasattr(args, "rps"):
        if args.concurrency < 1:
            problems.append("--concurrency must be >= 1")
        if args.rps <= 0:
            problems.append("--rps must be > 0")
        if args.max_attempts < 1:
            problems.append("--max-attempts must be >= 1")
        if args.max_elapsed <= 0 or args.max_wall <= 0:
            problems.append("--max-elapsed/--max-wall must be > 0")
        if args.backoff_base < 0 or args.backoff_cap < 0:
            problems.append("--backoff-base/--backoff-cap must be >= 0")
        if args.backoff_cap < args.backoff_base:
            problems.append("--backoff-cap must be >= --backoff-base")
        if args.connect_timeout <= 0 or args.read_timeout <= 0:
            problems.append("timeouts must be > 0")
    if problems:
        parser.error("; ".join(problems))


# --------------------------------------------------------------------------- helpers


def _emit(obj: dict, force_json: bool) -> None:
    """Results to stdout: JSON when piped/--json, a small table on a TTY."""
    if force_json or not sys.stdout.isatty():
        print(json.dumps(obj, indent=2, default=str))
        return
    summary = obj.get("summary", {})
    print(f"\n== {obj.get('command')} ==")
    for k, v in summary.items():
        print(f"  {k:<28} {v}")
    jobs = obj.get("jobs", [])
    if jobs:
        print(f"\n  {'ORDER ID':<20} {'STATE':<18} {'ATTEMPTS':<9} LAST ERROR")
        for j in jobs[:40]:
            print(
                f"  {j['client_order_id']:<20} {j['state']:<18} "
                f"{j.get('attempts', ''):<9} {j.get('last_error') or ''}"
            )
        if len(jobs) > 40:
            print(f"  ... and {len(jobs) - 40} more (use --json for the full list)")
    print()


def _job_dicts(store, job_ids: list[str]) -> list[dict]:
    out = []
    for jid in job_ids:
        j = store.get_job(jid)
        out.append(
            {
                "job_id": j.job_id,
                "client_order_id": j.client_order_id,
                "idempotency_key": j.idempotency_key,
                "state": j.state.value,
                "attempts": j.attempts,
                "service_job_id": j.service_job_id,
                "last_error": j.last_error,
            }
        )
    return out


def _install_signal_handlers(shutdown: threading.Event) -> None:
    def handler(signum, frame):
        jsonlog.warning("shutdown_requested", signal=signal.Signals(signum).name)
        shutdown.set()
        # A second Ctrl-C should kill immediately; restore default disposition.
        signal.signal(signal.SIGINT, signal.SIG_DFL)

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)


def _make_client(args) -> ServiceClient:
    timeouts = Timeouts(
        connect=getattr(args, "connect_timeout", 3.0),
        read=getattr(args, "read_timeout", 10.0),
    )
    return ServiceClient(
        args.base_url, timeouts,
        ca_bundle=args.ca_bundle, client_cert=args.client_cert, client_key=args.client_key,
    )


def _preflight(client: ServiceClient, args) -> dict | None:
    """Connectivity + identity check. None means unreachable (jobs untouched)."""
    health = client.preflight()
    if health is None:
        jsonlog.error(
            "service_unreachable",
            base_url=jsonlog.redact(_display_url(args.base_url)),
            hint="is flaky-service running? try: make service; all jobs remain safely PENDING",
        )
    return health


def _display_url(base_url: str) -> str:
    # Echo the URL without userinfo: people put credentials in URLs.
    try:
        return str(httpx.URL(base_url).copy_with(username=None, password=None))
    except Exception:
        return "<base-url>"


def _resolve_404_trust(store, health: dict, accept_404: bool) -> Trust404:
    """A 404 from the status endpoint only proves absence if the ledger that
    answered has not lost state. We remember the server's instance id; when it
    changes, 404s are distrusted until an operator passes --accept-404. The
    returned Trust404 re-verifies the instance AT 404 TIME, so a restart in
    the middle of a run is caught too, not just at preflight."""
    instance = health.get("instance")
    if instance is None:
        return Trust404.ALWAYS  # server offers no identity signal; documented assumption
    recorded = store.get_meta("server_instance")
    if recorded is None:
        store.set_meta("server_instance", str(instance))
        return Trust404(mode="verify", expected_instance=str(instance))
    if recorded == str(instance):
        return Trust404(mode="verify", expected_instance=recorded)
    if accept_404:
        jsonlog.warning(
            "server_instance_accepted", old=recorded, new=str(instance),
            hint="operator accepted the new server identity; 404s are trusted again",
        )
        store.set_meta("server_instance", str(instance))
        return Trust404(mode="verify", expected_instance=str(instance))
    jsonlog.warning(
        "server_instance_changed", old=recorded, new=str(instance),
        hint="404s from this server prove nothing (state may be lost); "
             "UNKNOWN jobs stay UNKNOWN unless you pass --accept-404",
    )
    return Trust404(mode="never")


def _reject_constant(name: str):
    raise ValueError(f"non-finite JSON constant {name} is not a valid order value")


def validate_order(payload: object) -> str | None:
    """Local risk gate: an obviously-invalid order must never cost a network
    call. The input contract (documented in the README):

      client_order_id  required, the caller's durable business identity
      symbol           required, non-empty string
      side             required, "buy" or "sell"
      qty              required, finite number > 0
      type             optional, "market" (default) or "limit"
      limit_price      required for limit orders, finite number > 0
    """
    if not isinstance(payload, dict):
        return "not a JSON object"
    order_id = payload.get("client_order_id")
    if not isinstance(order_id, str) or not 1 <= len(order_id) <= 128:
        return "missing or invalid 'client_order_id' (string, 1..128 chars)"
    if not isinstance(payload.get("symbol"), str) or not payload.get("symbol"):
        return "missing or invalid 'symbol'"
    if payload.get("side") not in ("buy", "sell"):
        return "'side' must be 'buy' or 'sell'"
    qty = payload.get("qty")
    if isinstance(qty, bool) or not isinstance(qty, (int, float)) or not math.isfinite(qty) \
            or qty <= 0:
        return "'qty' must be a finite number > 0"
    order_type = payload.get("type", "market")
    if order_type not in ("market", "limit"):
        return "'type' must be 'market' or 'limit'"
    price = payload.get("limit_price")
    if order_type == "limit":
        if isinstance(price, bool) or not isinstance(price, (int, float)) \
                or not math.isfinite(price) or price <= 0:
            return "limit orders need a finite 'limit_price' > 0"
    elif price is not None:
        return "'limit_price' only applies to limit orders"
    return None


def _policy_from(args) -> RetryPolicy:
    return RetryPolicy(
        max_attempts=args.max_attempts, max_elapsed=args.max_elapsed, max_wall=args.max_wall,
        backoff_base=args.backoff_base, backoff_cap=args.backoff_cap,
    )


def _record_run(store, args) -> None:
    policy = {
        k: v for k, v in vars(args).items()
        if k in ("command", "concurrency", "rps", "max_attempts", "max_elapsed",
                 "max_wall", "backoff_base", "backoff_cap", "base_url")
    }
    store.record_run_start(args.run_id, args.command, policy)


# --------------------------------------------------------------------------- commands


def cmd_submit(args) -> int:
    store = open_store(args.db)
    _record_run(store, args)
    shutdown = threading.Event()
    _install_signal_handlers(shutdown)

    def lines():
        if args.file == "-":
            for n, line in enumerate(sys.stdin, start=1):
                yield n, line.lstrip("﻿") if n == 1 else line
            return
        # utf-8-sig: tolerate the BOM that Windows tooling loves to prepend.
        with open(args.file, encoding="utf-8-sig") as f:
            yield from enumerate(f, start=1)

    rejected: list[dict] = []
    accepted = inserted = deduplicated = 0
    run_ids: list[str] = []
    file_job_ids: list[str] = []
    seen_job_ids: set[str] = set()
    try:
        for lineno, line in lines():
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line, parse_constant=_reject_constant)
            except (json.JSONDecodeError, ValueError) as e:
                rejected.append({"line": lineno, "error": f"invalid JSON: {e}"})
                continue
            problem = validate_order(payload)
            if problem:
                rejected.append({"line": lineno, "error": problem})
                continue
            row, disposition = store.insert_job(payload)
            if disposition == "conflict":
                rejected.append({
                    "line": lineno,
                    "error": f"client_order_id {row.client_order_id!r} already exists "
                             "with a DIFFERENT payload; refusing to guess which one to run",
                })
                continue
            accepted += 1
            inserted += disposition == "inserted"
            deduplicated += disposition == "duplicate"
            if row.job_id not in seen_job_ids:  # a file may repeat a line; the job is one
                seen_job_ids.add(row.job_id)
                file_job_ids.append(row.job_id)
                if row.state not in TERMINAL_STATES:
                    run_ids.append(row.job_id)
    except OSError as e:
        jsonlog.error("cannot_read_jobs_file", file=args.file, error=e.strerror or str(e))
        return ExitCode.USAGE_ERROR

    for r in rejected:
        jsonlog.warning("job_rejected_locally", line=r["line"], reason=r["error"])
    jsonlog.info(
        "jobs_ingested",
        accepted=accepted, inserted=inserted,
        deduplicated=deduplicated, rejected=len(rejected),
    )

    client = _make_client(args)
    trust = Trust404.ALWAYS
    try:
        if run_ids:
            health = _preflight(client, args)
            if health is None:
                return ExitCode.INTERNAL_ERROR
            trust = _resolve_404_trust(store, health, accept_404=False)

        stats = run_jobs(
            store, client, run_ids,
            policy=_policy_from(args),
            bucket=TokenBucket(args.rps),
            gate=PauseGate(),
            shutdown=shutdown,
            concurrency=max(1, args.concurrency),
            run_id=args.run_id,
            trust=trust,
        )
    finally:
        client.close()
        store.record_run_finish(args.run_id)

    states = store.states_for(file_job_ids)
    counts: dict[str, int] = {}
    for s in states:
        counts[s] = counts.get(s, 0) + 1

    code = for_states(states)
    if rejected and code in (ExitCode.OK, ExitCode.INCOMPLETE):
        code = ExitCode.FAILED_PERMANENT  # rejected lines will never execute; not a success
    if stats.worker_errors and code in (ExitCode.OK, ExitCode.INCOMPLETE):
        code = ExitCode.INTERNAL_ERROR
    if stats.interrupted:
        code = ExitCode.INTERRUPTED

    _emit(
        {
            "command": "submit",
            "summary": {
                "accepted": accepted,
                "rejected": len(rejected),
                "newly_inserted": inserted,
                "deduplicated": deduplicated,
                "claimed_by_other_worker": stats.claimed_elsewhere,
                "worker_errors": stats.worker_errors,
                **{f"state_{k}": v for k, v in sorted(counts.items())},
                "exit_code": int(code),
            },
            "metrics": stats.metrics.snapshot(),
            "rejected_lines": rejected,
            "jobs": _job_dicts(store, file_job_ids),
        },
        args.json,
    )
    if stats.interrupted:
        jsonlog.warning("interrupted", hint="state is committed; run `automation-cli resume`")
    return code


def cmd_resume(args) -> int:
    store = open_store(args.db)
    _record_run(store, args)
    shutdown = threading.Event()
    _install_signal_handlers(shutdown)

    client = _make_client(args)
    try:
        health = _preflight(client, args)
        if health is None:
            return ExitCode.INTERNAL_ERROR
        trust = _resolve_404_trust(store, health, accept_404=args.accept_404)

        # Safe only under the exclusive run lock (held by main): no live owner
        # can exist for these rows.
        swept = store.sweep_stale_in_flight(run_id=args.run_id)
        for job in swept:
            jsonlog.warning(
                "stale_in_flight_swept", job_id=job.job_id, client_order_id=job.client_order_id,
                state_from="IN_FLIGHT", state_to="UNKNOWN",
            )

        reconciled = resolve_all_unknowns(store, client, trust=trust, run_id=args.run_id)
        run_ids = [
            j.job_id
            for j in store.jobs_in_states(
                [JobState.PENDING, JobState.RETRY_WAIT, JobState.UNKNOWN]
            )
        ]
        stats = run_jobs(
            store, client, run_ids,
            policy=_policy_from(args),
            bucket=TokenBucket(args.rps),
            gate=PauseGate(),
            shutdown=shutdown,
            concurrency=max(1, args.concurrency),
            run_id=args.run_id,
            trust=trust,
        )
    finally:
        client.close()
        store.record_run_finish(args.run_id)

    counts = store.counts_by_state()
    states = [s for s, n in counts.items() for _ in range(n)]
    code = for_states(states)
    if stats.worker_errors and code in (ExitCode.OK, ExitCode.INCOMPLETE):
        code = ExitCode.INTERNAL_ERROR
    if stats.interrupted:
        code = ExitCode.INTERRUPTED
    _emit(
        {
            "command": "resume",
            "summary": {
                "stale_in_flight_swept": len(swept),
                "reconciled_found": reconciled["found"],
                "reconciled_failed": reconciled["failed"],
                "reconciled_not_found": reconciled["not_found"],
                "reconcile_untrusted_404": reconciled["untrusted_404"],
                "re_driven": len(run_ids),
                "claimed_by_other_worker": stats.claimed_elsewhere,
                "worker_errors": stats.worker_errors,
                **{f"state_{k}": v for k, v in sorted(counts.items())},
                "exit_code": int(code),
            },
            "metrics": stats.metrics.snapshot(),
            "jobs": _job_dicts(store, [j.job_id for j in store.all_jobs()]),
        },
        args.json,
    )
    return code


def cmd_reconcile(args) -> int:
    store = open_store(args.db)
    _record_run(store, args)
    client = _make_client(args)
    try:
        health = _preflight(client, args)
        if health is None:
            return ExitCode.INTERNAL_ERROR
        trust = _resolve_404_trust(store, health, accept_404=args.accept_404)
        outcomes = resolve_all_unknowns(store, client, trust=trust, run_id=args.run_id)
    finally:
        client.close()
        store.record_run_finish(args.run_id)

    if outcomes["unresolved"] or outcomes["untrusted_404"]:
        code = ExitCode.UNKNOWN_OUTCOME
    elif outcomes["not_found"] or outcomes["pending"]:
        code = ExitCode.INCOMPLETE  # resolved to re-drivable work; nothing is done yet
    else:
        code = ExitCode.OK
    _emit(
        {"command": "reconcile", "summary": {**outcomes, "exit_code": int(code)}},
        args.json,
    )
    if outcomes["not_found"]:
        jsonlog.info(
            "resubmission_authorized", count=outcomes["not_found"],
            hint="run `automation-cli resume` to resubmit them safely (same keys)",
        )
    return code


def cmd_status(args) -> int:
    store = open_store(args.db)
    if not args.ref:
        counts = store.counts_by_state()
        _emit(
            {
                "command": "status",
                "summary": {**{f"state_{k}": v for k, v in sorted(counts.items())},
                            "total": sum(counts.values())},
                "jobs": _job_dicts(store, [j.job_id for j in store.all_jobs()]),
            },
            args.json,
        )
        return ExitCode.OK

    job = store.find_job(args.ref)
    if job is None:
        jsonlog.error("no_such_job", ref=args.ref)
        return ExitCode.USAGE_ERROR
    _emit(
        {
            "command": "status",
            "summary": {
                "job_id": job.job_id,
                "client_order_id": job.client_order_id,
                "idempotency_key": job.idempotency_key,
                "state": job.state.value,
                "attempts_used": job.attempts,
                "service_job_id": job.service_job_id,
                "last_error": job.last_error,
                "created_at": job.created_at,
                "updated_at": job.updated_at,
            },
            "payload": json.loads(job.payload_json),
            "timeline": store.attempts_for(job.job_id),  # the audit trail
        },
        args.json,
    )
    return ExitCode.OK


def cmd_export(args) -> int:
    """Dead-letter feed: FAILED_PERMANENT jobs (by default) as JSONL, ready to
    inspect, amend, and resubmit under fresh client_order_ids."""
    store = open_store(args.db)
    wanted = args.state or ["FAILED_PERMANENT"]
    try:
        states = [JobState(s) for s in wanted]
    except ValueError:
        jsonlog.error("invalid_state", given=wanted,
                      valid=[s.value for s in JobState])
        return ExitCode.USAGE_ERROR
    rows = store.jobs_in_states(states)
    out = sys.stdout if args.output == "-" else open(args.output, "w", encoding="utf-8")
    try:
        for j in rows:
            out.write(json.dumps({
                "client_order_id": j.client_order_id,
                "state": j.state.value,
                "attempts": j.attempts,
                "last_error": j.last_error,
                "payload": json.loads(j.payload_json),
            }) + "\n")
    finally:
        if out is not sys.stdout:
            out.close()
    jsonlog.info("exported", count=len(rows), states=[s.value for s in states])
    return ExitCode.OK


def cmd_verify(args) -> int:
    """Audit tool: compares the client's records against the SERVER's ledger,
    in BOTH directions, including payload fingerprints. Uses the simulator's
    /admin endpoints — labeled loudly because the production code path must
    never depend on them.

    Verdicts: exit 0 only when every local job is terminal AND the succeeded
    set exactly matches the server's completed set with one execution each.
    Unfinished local work is exit 5 (nothing to attest yet). Any invariant
    violation is exit 1."""
    store = open_store(args.db)
    client = _make_client(args)
    try:
        try:
            ledger = client.admin_ledger().json()
            stats = client.admin_stats().json()
        except Exception:
            jsonlog.error(
                "verify_needs_admin_endpoint",
                hint="verify is an audit harness against flaky-service's "
                     "/admin/ledger; it is not a production feature",
            )
            return ExitCode.INTERNAL_ERROR
    finally:
        client.close()

    jobs = store.all_jobs()
    by_key = {j.idempotency_key: j for j in jobs}
    succeeded = {j.idempotency_key for j in jobs if j.state == JobState.SUCCEEDED}
    nonterminal = [j for j in jobs if j.state not in
                   (JobState.SUCCEEDED, JobState.FAILED_PERMANENT)]
    server_jobs: dict = ledger.get("jobs", {})
    completed_server = {k for k, v in server_jobs.items() if v.get("status") == "completed"}

    problems: list[str] = []
    for key in sorted(succeeded - completed_server):
        problems.append(f"succeeded locally but not completed on server: {key}")
    for key in sorted(completed_server - succeeded):
        job = by_key.get(key)
        where = job.state.value if job else "NOT IN CLIENT DB"
        problems.append(f"executed on server but local state is {where}: {key}")
    for key, entry in sorted(server_jobs.items()):
        if entry.get("process_count", 0) > 1:
            problems.append(f"DUPLICATE EXECUTION ({entry['process_count']}x): {key}")
        job = by_key.get(key)
        if job is not None and entry.get("payload_hash") not in (None, job.payload_hash):
            problems.append(f"payload fingerprint mismatch for {key}")

    if problems:
        verdict, code = "INCONSISTENT", ExitCode.INTERNAL_ERROR
    elif nonterminal:
        verdict, code = "UNRESOLVED", ExitCode.INCOMPLETE
    else:
        verdict, code = "CONSISTENT", ExitCode.OK

    proof = (
        f"PROOF: {len(jobs)} jobs tracked, {len(succeeded)} succeeded, "
        f"{ledger.get('total_executions', 0)} server-side executions, "
        f"{ledger.get('duplicate_executions', 0)} duplicates, "
        f"{stats.get('requests', 0)} POSTs ({stats.get('replays', 0)} idempotent replays)"
        f" | {verdict}"
    )
    _emit(
        {
            "command": "verify",
            "summary": {
                "jobs_tracked": len(jobs),
                "jobs_succeeded": len(succeeded),
                "jobs_nonterminal": len(nonterminal),
                "server_keys": ledger.get("total_keys", 0),
                "server_completed_keys": len(completed_server),
                "server_executions": ledger.get("total_executions", 0),
                "duplicate_executions": ledger.get("duplicate_executions", 0),
                "client_posts": stats.get("requests", 0),
                "idempotent_replays": stats.get("replays", 0),
                "problems": problems,
                "verdict": verdict,
                "proof": proof,
                "exit_code": int(code),
            },
        },
        args.json,
    )
    # The human-readable PROOF line must not corrupt the stdout JSON contract:
    # on a TTY (table mode) it belongs on stdout; when piped/--json the same
    # string is inside the JSON summary.
    if not (args.json or not sys.stdout.isatty()):
        print(proof)
    return code


# --------------------------------------------------------------------------- main


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _validate_config(parser, args)  # exits 2 on bad config, before any side effect
    args.run_id = uuid.uuid4().hex[:12]
    verbosity = 1 if args.verbose else -1 if args.quiet else 0
    secrets = [os.environ.get(TOKEN_ENV_VAR), os.environ.get(SIGNING_KEY_ENV_VAR)]
    jsonlog.setup(
        verbosity,
        secret_values=[s for s in secrets if s],
        static_fields={"run_id": args.run_id},
    )

    commands = {
        "submit": cmd_submit,
        "status": cmd_status,
        "resume": cmd_resume,
        "reconcile": cmd_reconcile,
        "export": cmd_export,
        "verify": cmd_verify,
    }
    # Run coordination (see runlock.py): submitters share the lock — the CAS
    # claim makes concurrent submits safe. resume is exclusive — sweeping
    # stale claims is only correct when no other run is alive to own them.
    lock_mode = {"submit": False, "reconcile": False, "resume": True}
    try:
        if args.command in lock_mode:
            with make_run_lock(args.db, exclusive=lock_mode[args.command]):
                return int(commands[args.command](args))
        return int(commands[args.command](args))
    except KeyboardInterrupt:
        jsonlog.warning("interrupted", hint="state is committed; run `automation-cli resume`")
        return ExitCode.INTERRUPTED
    except RunLockHeld as exc:
        jsonlog.error("run_lock_held", detail=str(exc))
        return ExitCode.INTERNAL_ERROR
    except Exception as exc:
        jsonlog.error("internal_error", error=jsonlog.redact(f"{type(exc).__name__}: {exc}"))
        return ExitCode.INTERNAL_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
