# automation-cli

[![ci](https://github.com/mrmuhammadazeemrao/automation-cli/actions/workflows/ci.yml/badge.svg)](https://github.com/mrmuhammadazeemrao/automation-cli/actions/workflows/ci.yml)

A command-line tool that submits jobs to an unreliable external service and makes sure each
job runs exactly once, even when the service returns 500s, times out after doing the work,
drops connections mid-response, rate limits us, or the CLI itself is killed mid-batch.

The repo has two programs. `automation-cli` is the client. `flaky-service` is the simulated
unreliable service (the assessment doesn't provide one), with seeded fault injection and its
own execution ledger, so every claim the client makes can be checked against what the server
actually did.

## Setup

Requirements: Python 3.11+, macOS or Linux (WSL works), `make`. No accounts, no API keys,
no Docker.

```bash
git clone https://github.com/mrmuhammadazeemrao/automation-cli && cd automation-cli
make setup    # creates .venv and installs the package (one runtime dependency: httpx)
make demo     # under a minute: chaos, a crash at the worst moment, a restart, and a proof
make test     # 168 tests, under a minute
make chaos    # optional soak: 200 jobs at ~60% fault rate
```

`make setup` finds a Python 3.11+ interpreter automatically (it checks `python3.13`,
`python3.12`, `python3.11`, then `python3`). If yours lives elsewhere, point it there:
`make setup PYTHON=/path/to/python3.12`.

To drive it by hand:

```bash
make service                                                 # terminal 1
.venv/bin/automation-cli submit --file examples/jobs.jsonl   # terminal 2
.venv/bin/automation-cli status
.venv/bin/automation-cli verify
```

The demo ends with a line like this, checked against the server's own ledger:

```text
PROOF: 20 jobs tracked, 20 succeeded, 20 server-side executions, 0 duplicates,
34 POSTs (0 idempotent replays) | CONSISTENT
```

## How it works

Each job line carries a caller-supplied `client_order_id`. That is the business identity:
submitting the same id twice with the same payload is a no-op, and the same id with a
different payload is refused outright. The payload hash detects conflicts; it is never used
as identity, because two intentionally identical orders are still two orders.

Before anything touches the network, the job row and a fresh idempotency key are committed
to SQLite. Every attempt journals its intent before sending, so a crash can never leave a
request in the air without durable evidence. Retries, resumes, and restarts always reuse
the same key.

Jobs move through six states, enforced by an explicit allow-list in
[state.py](src/automation_cli/state.py):

```mermaid
stateDiagram-v2
    [*] --> PENDING: row + key committed, nothing sent
    PENDING --> IN_FLIGHT: claimed, intent journaled
    IN_FLIGHT --> SUCCEEDED: body says completed, key echo verified
    IN_FLIGHT --> RETRY_WAIT: definite retryable (5xx, connect error, 429)
    IN_FLIGHT --> UNKNOWN: ambiguous, or accepted-but-pending
    IN_FLIGHT --> FAILED_PERMANENT: rejected (4xx or business failure)
    RETRY_WAIT --> IN_FLIGHT: due, budget remains, same key
    RETRY_WAIT --> SUCCEEDED: budget spent, final probe found it completed
    RETRY_WAIT --> FAILED_PERMANENT: budget spent, final probe agrees it failed
    UNKNOWN --> SUCCEEDED: reconciled, server has it
    UNKNOWN --> RETRY_WAIT: trusted 404, safe to resend
    UNKNOWN --> FAILED_PERMANENT: server says failed
    SUCCEEDED --> [*]
    FAILED_PERMANENT --> [*]
```

The rule underneath everything: an outcome is only retried when we can prove the request
was not processed, or the server said try again. Anything ambiguous goes to UNKNOWN and is
resolved by asking the server about our key (a read), never by resending. A 404 answer only
counts as proof of absence while the server's identity is unchanged; if the service restarts
with a fresh ledger, 404s are distrusted and an operator has to approve resubmission with
`reconcile --accept-404`.

Success is also stricter than "got a 2xx". The response body must parse, echo our
idempotency key, and carry a terminal `completed` status. A 202 with `queued` parks the job
and polls. A 200 with `failed` is a permanent failure. Server-assigned job ids are never
trusted as identity; the simulator hands out colliding ones on purpose.

Concurrency is safe at three layers: a compare-and-swap claim decides which worker owns a
job (with a fencing token, so a stale worker can't overwrite the new owner's result), the
database enforces uniqueness, and the server's idempotency ledger replays rather than
re-executes. Runs coordinate through an OS file lock: submitters share it, `resume` needs it
exclusively, and the OS releases it on process death, so a free lock proves the previous run
is really gone.

## Failure handling

Every behavior named in the brief, what the client does about it, and the test that proves
it (all in `tests/integration/`):

| Service behavior | Classified as | What happens | Test |
| --- | --- | --- | --- |
| HTTP 500 | retryable | backoff with full jitter, retry with the same key | `test_http_500_retried_until_success` |
| 500s until the budget is gone | permanent, but only after a final probe | ask the server first; a 500 can fire after the side effect | `test_exhausted_job_that_actually_executed_is_recovered_not_failed` |
| Timeout after the server processed | ambiguous | UNKNOWN, reconcile by key, adopt the result | `test_read_timeout_is_processed_without_response` |
| HTTP 429 with Retry-After | flow control | the whole pool pauses; costs no budget of any kind | `test_429_honors_retry_after_and_costs_no_budget` |
| Processed, zero response bytes | ambiguous | UNKNOWN, reconcile, adopt; exactly one execution | `test_processed_then_dropped_connection` |
| 200 with a truncated body | ambiguous | a status line is not proof | `test_mid_body_disconnect_not_trusted_as_success` |
| 202 accepted, still queued | pending | park and poll until terminal | `test_accepted_pending_is_polled_not_celebrated` |
| 200 with status failed | permanent | a rejected order is not a filled order | `test_server_side_business_failure_is_permanent_not_success` |
| Duplicate request IDs from the server | n/a | never identity; the echoed idempotency key is verified instead | `test_duplicate_service_job_ids_never_confuse_identity` |
| Service down | preflight fails | exit 1 in milliseconds, all jobs still PENDING | `test_service_down_preflight_is_1_and_jobs_stay_pending` |
| Client crash mid-attempt | swept on resume | orphaned attempt charged to the budget, outcome reconciled | `test_crash_after_commit_before_ack.py` |
| Server restart with lost state | distrusted 404 | stays UNKNOWN until an operator accepts | `test_404_after_server_restart_is_distrusted` |

## Job file format

One JSON object per line:

```json
{"client_order_id": "ord-2026-0001", "symbol": "AAPL", "side": "buy", "qty": 100, "type": "limit", "limit_price": 189.50}
```

(One JSON object per line, no wrapping. See [examples/jobs.jsonl](examples/jobs.jsonl).)

`client_order_id`, `symbol`, `side` (buy/sell) and `qty` (finite, > 0) are required.
`type` is market (default) or limit; limit orders need a positive `limit_price`. Invalid
lines, NaN/Infinity values, and conflicting resubmissions are rejected locally before any
network traffic.

## Commands and exit codes

```text
automation-cli [--db PATH|POSTGRES_DSN] [--base-url URL] [--json] [-v|-q] <command>

  submit --file jobs.jsonl   validate, dedupe, drive jobs to a terminal state
  status [REF]               summary, or one job's full attempt timeline (the audit trail)
  resume                     after a crash or interrupt: sweep, reconcile, re-drive
  reconcile [--accept-404]   resolve UNKNOWN jobs by key (read-only, idempotent)
  export [--state S]         dead-letter feed: failed jobs as JSONL
  verify                     audit against the simulator's ledger (test harness, not prod)
```

Results go to stdout (JSON when piped, a table on a TTY); logs are JSON lines on stderr.
`submit --file jobs.jsonl | jq .summary` works mid-chaos.

| Exit | Meaning |
| --- | --- |
| 0 | every job SUCCEEDED |
| 1 | internal error, service unreachable (jobs untouched), or another run holds the lock |
| 2 | usage or config error, rejected before any side effect |
| 3 | at least one job failed permanently (or was rejected by validation) |
| 4 | at least one job UNKNOWN after reconciliation; an operator must look |
| 5 | at least one job still non-terminal; not done is not success |
| 130 | interrupted; state is committed, `resume` continues |

Precedence: 4 beats 3 beats 5 beats 0. Not knowing whether an order executed is worse than
knowing it failed.

## Assumptions

- The service exposes `GET /jobs/{key}` for reconciliation and honors idempotency keys
  (executed keys replay, never re-execute), like real payment and broker APIs. Without a
  status endpoint, UNKNOWN can only be resolved by a human, which is what exit 4 signals.
- A 404 from the status endpoint is only trusted while the server's instance id (from
  `/healthz`) is unchanged. Run the simulator with `--ledger FILE` to make its state survive
  restarts, the way a real service would.
- Identical `client_order_id` means the same logical order. Amending an order needs a new id.
- Local state is private (0600) but not encrypted at rest; response bodies are persisted only
  as a whitelisted, sanitized subset.
- Plain HTTP is allowed to loopback only; anything else needs HTTPS (or an explicit
  `--allow-http`). Secrets come from environment variables, never flags or config files.

## Trade-offs

- **SQLite by default, PostgreSQL optional.** A single-host CLI wants durable local state
  with real constraints, not a server. For multi-host workers, `--db postgresql://...`
  switches to the Postgres backend (`pip install "automation-cli[pg]"`), which uses
  FOR UPDATE SKIP LOCKED claims and advisory run locks with the same semantics.
- **Hand-rolled retry logic instead of a library.** Deciding which failures are safe to
  retry is the core correctness decision here; a `@retry` decorator hides exactly that, and
  stock configs happily retry read timeouts, which is the double-submit bug.
- **Threads, not asyncio.** Bounded parallelism of a few HTTP calls doesn't need an event
  loop, and crash-safety reasoning stays readable.
- **stdlib HTTP server for the simulator.** Two required faults (drop after processing, cut
  mid-body) need the socket closed at an exact byte; web frameworks buffer that brokenness
  away.
- **A rejected line fails the run (exit 3), it doesn't just warn.** An order that will never
  execute is not a partial success.
- **`verify` is an audit harness, not a feature.** The production path (submit, reconcile,
  resume) touches only public endpoints.

## What I'd improve with another day

- Encrypt local state at rest (SQLCipher or OS keychain-wrapped keys); today it is 0600
  plaintext.
- Fleet-wide rate limit coordination. The 429 gate is shared across processes on one state
  DB, but separate hosts with separate DBs still throttle independently.
- Contract tests against a real broker sandbox (Alpaca paper trading is the obvious pick),
  to validate the response contract against something I don't control.
- Partial fills and order amendments; the current model treats an order as all-or-nothing.
- A packaged runbook for unattended operation: systemd units, log shipping, and alerting on
  exit codes 4 and 5, which are exactly the "wake a human" signals.

## Testing

`make test` runs 168 tests in under a minute against the real simulator on ephemeral
ports, with no HTTP mocking. Highlights: crash-window tests that kill the process at
injected points and assert exactly one server-side execution per key; a two-process race on
one state DB that must end with zero idempotent replays (the client alone prevents the
double-send, not the server); property-based state machine checks (hypothesis); HMAC request
signing and HTTPS verification tests; and the optional Postgres backend tested against a
throwaway postgres spun up by the fixture (skipped if postgres isn't installed).

Deliberately untested: table rendering, argparse plumbing, and the simulator's RNG
distribution. The tests are spent where the money is.
