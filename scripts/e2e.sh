#!/usr/bin/env bash
# End-to-end check: build and start the stack with Docker Compose, run the
# vendor simulator over several seeds, then smoke-test the webhook contract.
# The stack is left running for inspection; set E2E_DOWN=1 to stop it.
set -euo pipefail

cd "$(dirname "$0")/.."

BASE_URL="${BASE_URL:-http://localhost:8080}"
SECRET="${SECRET:-local-dev-secret}"
SEEDS="${SEEDS:-1 2 3 4 5}"

failures=0
summary=()
pass() { summary+=("PASS  $1"); echo "PASS  $1"; }
fail() { summary+=("FAIL  $1"); echo "FAIL  $1" >&2; failures=$((failures + 1)); }

finish() {
  echo
  echo "=== e2e summary ==="
  printf '%s\n' "${summary[@]}"
  if [[ "${E2E_DOWN:-0}" == "1" ]]; then
    docker compose down
  fi
  if ((failures > 0)); then
    echo "$failures failure(s)" >&2
    exit 1
  fi
  echo "all e2e checks passed"
}
trap finish EXIT

docker compose up -d --build --wait

ready=0
for _ in $(seq 1 60); do
  if curl -fsS -o /dev/null "$BASE_URL/readyz"; then
    ready=1
    break
  fi
  sleep 1
done
if ((ready == 0)); then
  fail "readyz did not answer 200 within 60s"
  docker compose logs app | tail -50 >&2
  exit 1
fi
pass "readyz"

sim_log=$(mktemp)
for seed in $SEEDS; do
  if node simulator/sim.mjs --url "$BASE_URL/webhooks/calls" --secret "$SECRET" \
      --pack all --seed "$seed" >"$sim_log" 2>&1; then
    pass "simulator --pack all --seed $seed"
  else
    fail "simulator --pack all --seed $seed"
    cat "$sim_log" >&2
  fi
done
rm -f "$sim_log"

sign() { printf '%s' "$1" | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $NF}'; }

# post BODY [SIGNATURE] -> prints "<status> <response body>"
post() {
  local args=(-sS -o "$tmp" -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data-binary "$1")
  if [[ -n "${2:-}" ]]; then
    args+=(-H "X-Signature: sha256=$2")
  fi
  local code
  code=$(curl "${args[@]}" "$BASE_URL/webhooks/calls")
  echo "$code $(cat "$tmp")"
}

# expect NAME WANT_STATUS WANT_BODY_SUBSTRING RESPONSE
expect() {
  local name=$1 want=$2 substr=$3 got=$4
  if [[ "${got%% *}" == "$want" && "$got" == *"$substr"* ]]; then
    pass "$name -> $want"
  else
    fail "$name: want $want with '$substr', got: $got"
  fi
}

tmp=$(mktemp)
smoke_run="e2e-smoke-$(date +%s)-$$"
valid=$(printf '{"event_id":"%s-1","run_id":"%s","type":"call.queued","occurred_at":"2026-12-24T10:00:00Z","call_id":"c1","data":{}}' "$smoke_run" "$smoke_run")
unknown=$(printf '{"event_id":"%s-2","run_id":"%s","type":"call.transferred","occurred_at":"2026-12-24T10:00:01Z","call_id":"c1","data":{}}' "$smoke_run" "$smoke_run")
invalid='{"event_id":"x","run_id":'

expect "unsigned POST" 401 '"unauthorized"' "$(post "$valid")"
expect "invalid body, valid signature" 400 '"invalid_json"' "$(post "$invalid" "$(sign "$invalid")")"
expect "unknown type" 200 '"ignored"' "$(post "$unknown" "$(sign "$unknown")")"
expect "first POST" 202 '"accepted"' "$(post "$valid" "$(sign "$valid")")"
expect "identical second POST" 200 '"duplicate"' "$(post "$valid" "$(sign "$valid")")"
rm -f "$tmp"
