#!/usr/bin/env bash
# The story, in well under a minute: seeded chaos, a deterministic crash at the
# worst moment (after the server processed an order, before the client recorded
# it), a resume, a server restart, and a ledger-backed proof that nothing
# executed twice. Every step's exit code is asserted; the demo fails closed.
set -u -o pipefail

BIN="${DEMO_BIN:-.venv/bin}"
PORT="${DEMO_PORT:-8347}"
BASE="http://127.0.0.1:${PORT}"
DB="demo.db"
LEDGER="demo-ledger.json"
PY="$BIN/python"
CLI=("$BIN/automation-cli" --db "$DB" --base-url "$BASE")
TUNING=(--rps 6 --read-timeout 2 --backoff-base 0.3 --backoff-cap 3)
SERVER_ARGS=(--port "$PORT" --seed 42 --ledger "$LEDGER"
  --p-500 0.20 --p-429 0.08 --p-timeout 0.08 --p-drop 0.10 --p-cut 0.06
  --hang-seconds 4 --retry-after 2)

WORK="$(mktemp -d -t automation-demo.XXXXXX)"  # per-run scratch; no shared-machine collisions
SERVER_PID=""
cleanup() {
  [[ -n "$SERVER_PID" ]] && kill "$SERVER_PID" 2>/dev/null
  rm -rf "$WORK"
  return 0
}
trap cleanup EXIT

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[31mDEMO FAILED: %s\033[0m\n' "$*"; exit 1; }

expect() {  # expect <exit code> <command...>
  local want="$1"; shift
  "$@"
  local got=$?
  [[ "$got" == "$want" ]] || fail "\`$1 ...\` exited $got, expected $want"
  printf '\033[2m    exit code: %s (as expected)\033[0m\n' "$got"
}

check() {  # check <python expression over summary `s`> <json file>
  "$PY" - "$2" "$1" <<'PYEOF' || fail "assertion failed: $1"
import json, sys
s = json.load(open(sys.argv[1]))["summary"]
expr = sys.argv[2]
assert eval(expr), f"wanted {expr}, got {s}"
print("    checked:", expr)
PYEOF
}

start_server() {
  "$BIN/flaky-service" "${SERVER_ARGS[@]}" 2>>server-demo.log &
  SERVER_PID=$!
  disown "$SERVER_PID" 2>/dev/null || true  # no "Terminated" job-control notice when we kill it
  for _ in $(seq 1 40); do
    "$PY" -c "import httpx; httpx.get('$BASE/healthz', timeout=0.3)" 2>/dev/null && return 0
    sleep 0.25
  done
  fail "flaky-service did not come up on port $PORT (override: DEMO_PORT=8500 make demo)"
}

rm -f "$DB" "$DB-wal" "$DB-shm" "$DB.lock" "$LEDGER" server-demo.log

step "Start flaky-service: seeded chaos (500s, 429s, timeouts, dropped & cut connections)"
start_server
echo "    up on $BASE (fault log: server-demo.log)"

step "Submit 20 orders, and crash at the WORST moment: after the server processed
    an order but before we recorded it (AUTOMATION_CLI_CRASH_AFTER, our kill -9)"
expect 137 env AUTOMATION_CLI_CRASH_AFTER=after-send-before-record \
  "${CLI[@]}" -q submit --file examples/jobs.jsonl --concurrency 4 "${TUNING[@]}"

step "Where did the crash leave us? Committed state; one order in doubt, nothing lost"
"${CLI[@]}" -q --json status > "$WORK/status.json"
check "s.get('state_IN_FLIGHT', 0) >= 1" "$WORK/status.json"
"$PY" -c "import json, sys; print('   ', json.load(open(sys.argv[1]))['summary'])" "$WORK/status.json"

step "resume: sweep the stale claim, reconcile the in-doubt order BY KEY, re-drive the rest
    (same idempotency keys, live chaos, JSON logs on stderr)"
"${CLI[@]}" --json resume "${TUNING[@]}" > "$WORK/resume.json"
code=$?
[[ "$code" == 0 ]] || fail "resume exited $code"
check "s['stale_in_flight_swept'] >= 1" "$WORK/resume.json"
check "s['reconciled_found'] >= 1" "$WORK/resume.json"
check "s.get('state_SUCCEEDED', 0) == 20" "$WORK/resume.json"
echo "    the in-doubt order was resolved by a read, not a blind resend"

step "Restart the service. Its idempotency ledger is persistent, so our records must still hold"
kill "$SERVER_PID" 2>/dev/null; wait "$SERVER_PID" 2>/dev/null; SERVER_PID=""
start_server
echo "    restarted with the same ledger file"

step "reconcile: read-only and idempotent, safe to run any number of times"
expect 0 "${CLI[@]}" -q reconcile

step "verify: cross-check our records against the server's ground-truth execution ledger"
"${CLI[@]}" -q --json verify > "$WORK/verify.json"
code=$?
[[ "$code" == 0 ]] || fail "verify exited $code"
check "s['verdict'] == 'CONSISTENT'" "$WORK/verify.json"
check "s['duplicate_executions'] == 0" "$WORK/verify.json"
"$PY" -c "import json, sys; print('    ' + json.load(open(sys.argv[1]))['summary']['proof'])" "$WORK/verify.json"

step "Done: 20 orders through chaos, one crash, one restart, zero duplicates."
