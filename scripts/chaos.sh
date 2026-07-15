#!/usr/bin/env bash
# Soak test: 200 jobs at cranked fault rates, then the ledger proof and the
# fault histogram. Unseeded by design: the invariant must hold under ANY
# chaos, not just the demo's. Fails closed on any unexpected exit code.
set -u -o pipefail

BIN="${DEMO_BIN:-.venv/bin}"
PORT="${DEMO_PORT:-8348}"
BASE="http://127.0.0.1:${PORT}"
DB="chaos.db"
PY="$BIN/python"
CLI=("$BIN/automation-cli" --db "$DB" --base-url "$BASE")

SERVER_PID=""
cleanup() { [[ -n "$SERVER_PID" ]] && kill "$SERVER_PID" 2>/dev/null; return 0; }
trap cleanup EXIT

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[31mCHAOS RUN FAILED: %s\033[0m\n' "$*"; exit 1; }

rm -f "$DB" "$DB-wal" "$DB-shm" "$DB.lock" chaos-client.log server-chaos.log
JOBS="$(mktemp -t chaos-jobs.XXXXXX)"
N_JOBS=200
"$PY" -c "
import json, random, uuid
rng = random.Random()
symbols = ['AAPL','MSFT','GOOG','AMZN','NVDA','META','TSLA','JPM','V','KO']
with open('$JOBS', 'w') as f:
    for i in range($N_JOBS):
        f.write(json.dumps({'client_order_id': f'chaos-{uuid.uuid4().hex[:12]}',
                            'symbol': rng.choice(symbols),
                            'side': rng.choice(['buy','sell']),
                            'qty': rng.randint(1, 500)}) + '\n')
" || fail "could not generate the jobs file"
generated=$(wc -l < "$JOBS" | tr -d '[:space:]')
[[ "$generated" == "$N_JOBS" ]] || fail "expected $N_JOBS jobs, generated $generated"

step "Start flaky-service with ~60% fault rate (unseeded)"
"$BIN/flaky-service" --port "$PORT" \
  --p-500 0.30 --p-429 0.10 --p-timeout 0.05 --p-drop 0.10 --p-cut 0.05 \
  --hang-seconds 3 --retry-after 1 2>server-chaos.log &
SERVER_PID=$!
disown "$SERVER_PID" 2>/dev/null || true  # suppress the job-control "Terminated" notice on cleanup
for _ in $(seq 1 40); do
  "$PY" -c "import httpx; httpx.get('$BASE/healthz', timeout=0.3)" 2>/dev/null && break
  sleep 0.25
done
"$PY" -c "import httpx; httpx.get('$BASE/healthz', timeout=0.3)" 2>/dev/null \
  || fail "service did not start on port $PORT (override: DEMO_PORT=8500)"

step "Submit 200 jobs, concurrency 8 (client log: chaos-client.log)"
time "${CLI[@]}" -q submit --file "$JOBS" \
  --concurrency 8 --rps 40 --read-timeout 1.5 \
  --backoff-base 0.2 --backoff-cap 2 --max-attempts 8 2>chaos-client.log
code=$?
[[ "$code" == 0 ]] || fail "submit exited $code (see chaos-client.log)"
echo "    submit exit code: 0"

step "verify against the server ledger"
"${CLI[@]}" -q --json verify > /tmp/chaos-verify.json
code=$?
[[ "$code" == 0 ]] || fail "verify exited $code"
N_JOBS="$N_JOBS" "$PY" -c "
import json, os
s = json.load(open('/tmp/chaos-verify.json'))['summary']
n = int(os.environ['N_JOBS'])
assert s['verdict'] == 'CONSISTENT', s
assert s['duplicate_executions'] == 0, s
assert s['jobs_tracked'] == n, f'expected {n} jobs tracked, got {s[\"jobs_tracked\"]}'
assert s['jobs_succeeded'] == n, f'expected {n} succeeded, got {s[\"jobs_succeeded\"]}'
print('    ' + s['proof'])
" || fail "verify assertions failed"

step "fault histogram (what the client actually survived)"
"$PY" -c "
import httpx, json
stats = httpx.get('$BASE/admin/stats').json()
print('    requests:', stats['requests'], ' idempotent replays:', stats['replays'])
print('    faults:  ', json.dumps(stats['faults']))
"
rm -f "$JOBS"
step "Chaos soak passed."
