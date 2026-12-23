#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

docker compose up -d --wait db
export TEST_DATABASE_URL="${TEST_DATABASE_URL:-postgres://app:app@localhost:55432/calls?sslmode=disable}"

go test -race -tags integration -coverpkg=./internal/... -coverprofile=cover.out ./internal/...
total=$(go tool cover -func=cover.out | tail -1)
echo "$total"
if [[ "$(awk '{print $NF}' <<<"$total")" != "100.0%" ]]; then
  echo "coverage below 100.0%" >&2
  exit 1
fi
