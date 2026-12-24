# Live call center dashboard

A Go service that ingests signed telephony webhooks (duplicates, late, out-of-order and forged requests included), stores them durably in Postgres, and serves `GET /api/stats` plus a live supervisor dashboard over Server-Sent Events.

Design: [DESIGN.md](DESIGN.md). AI usage: [AI_NOTES.md](AI_NOTES.md).

## Prerequisites

| Tool | Version | Needed for |
|---|---|---|
| Docker Engine | 24+ with Compose v2 (`docker compose`) | running the service (app + Postgres 17) |
| Node.js | 18+ | running the vendor simulator only |
| Go | 1.27 | running the tests outside Docker only |

No account is needed: everything runs locally with Docker Compose. Ports 8080 and 55432 must be free (Compose publishes Postgres on host port 55432, not 5432, so a local Postgres doesn't clash).

## Setup and start

```bash
git clone https://github.com/srkjoshi/call-center-dashboard.git
cd call-center-dashboard
cp .env.example .env
docker compose up -d --build --wait
```

`--wait` returns once Postgres is healthy and the app container is running. The app applies its migrations at startup.

Stop it with `docker compose down` (add `-v` to delete the data).

## Local URLs

| What | URL |
|---|---|
| Dashboard | http://localhost:8080/ |
| Webhook (POST) | http://localhost:8080/webhooks/calls |
| Stats | http://localhost:8080/api/stats?run_id=<run_id> |
| Prometheus metrics | http://localhost:8080/metrics |
| Liveness | http://localhost:8080/healthz |
| Readiness (database ping) | http://localhost:8080/readyz |

The service also serves `/api/runs` (run selector), `/api/runs/{run_id}/snapshot` and the SSE stream `/api/runs/{run_id}/stream` that the dashboard uses.

## Run the simulator against it

```bash
node simulator/sim.mjs --url http://localhost:8080/webhooks/calls --secret local-dev-secret --pack all
```

It ends with `10 of 10 checks passed`. `local-dev-secret` is the sample value of `WEBHOOK_SECRETS` in `.env.example`. Add `--rate 3` to watch the dashboard update, or `--seed <n>` to change the data.

## Load test

```bash
node loadtest/scale.mjs --url http://localhost:8080/webhooks/calls --secret local-dev-secret --runs 500 --concurrency 64
```

`loadtest/scale.mjs` reuses the simulator's event generator to send many runs at once, interleaved and signed like the vendor. It reports throughput, the status mix, retries, ack latency p50/p95/p99/max, and the group-commit batch count and average size from `/metrics`. Then it polls `/api/stats` until every run matches its expected answer, and reports how many runs are correct and how long that took after the last POST. It prints a summary to stderr and a JSON report to stdout, and exits 0 only if every event was delivered and every run is correct. Add `--rate <req/s>` to cap the send rate and `--settle-ms <ms>` to wait longer. Run `--help` for all flags.

Measured on a laptop (Docker, 2 vCPUs, local Postgres; leave a margin): 500 runs (24.8k events) at 7.1k req/s, p99 ack 20 ms, all runs correct 2.9 s after the last POST. 2,000 runs (99.5k events, `--runs 2000 --concurrency 128`) at 9.2–9.7k req/s, p99 ack 25–27 ms, no 503s, all runs correct 15–17 s after the last POST.

## Environment variables

All of them are listed in [`.env.example`](.env.example) with safe sample values. **The webhook secret is `WEBHOOK_SECRETS`.**

| Variable | Sample | Meaning |
|---|---|---|
| `PORT` | `8080` | HTTP port |
| `APP_ENV` | `development` | `development` or `production` |
| `DATABASE_URL` | `postgres://app:app@localhost:55432/calls?sslmode=disable` | Postgres DSN. Compose overrides it for the app container (host `db`, port 5432) |
| `WEBHOOK_AUTH_MODE` | `hmac` | `hmac`, `token`, `hmac+token`, or `none` (development only) |
| `WEBHOOK_SECRETS` | `local-dev-secret` | **Webhook HMAC secret(s)**, comma-separated; any one matching passes (rotation) |
| `WEBHOOK_TOKENS` | (empty) | Bearer token(s) for `token` / `hmac+token` mode, comma-separated |
| `DASHBOARD_TOKEN` | (empty) | Optional; when set, protects the dashboard, `/api/runs*` (runs, snapshot, SSE stream) and `/api/config` |
| `INGEST_BATCH_MAX` | `500` | Most events per group commit |
| `INGEST_BATCH_WAIT` | `5ms` | Longest a batch waits for more events |
| `INGEST_QUEUE_SIZE` | `10000` | Ingest queue capacity; beyond it webhooks get 503 + `Retry-After` |
| `INGEST_ACK_TIMEOUT` | `2s` | Answer 503 before the vendor's 3 s timeout |
| `PROJECTOR_SHARDS` | `8` | Projector workers (events sharded by `run_id`) |
| `SLA_ALERT_THRESHOLD` | `80` | Dashboard SLA alert threshold, percent |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

Invalid configuration stops the server at startup with a message naming the variable.

### Webhook auth modes

- `hmac` (default): `X-Signature: sha256=<hex>`, HMAC-SHA256 of the raw body, constant-time compare. This is what the simulator sends.
- `token`: `Authorization: Bearer <token>`, checked against `WEBHOOK_TOKENS`.
- `hmac+token`: both must pass.
- `none`: development only; the server refuses to start with it when `APP_ENV=production`.

A failed check answers `401` and nothing is stored.

## Tests

Unit and integration tests, with the race detector and a 100% statement-coverage gate over `./internal/...` (Go 1.27 and Docker needed; needs `.env` from the setup step, because Compose reads it):

```bash
scripts/coverage.sh
```

It starts the compose `db` service (`docker compose up -d --wait db`) and points the Postgres integration tests at it. To use another database, set `TEST_DATABASE_URL`; it must be a URL (the default is `postgres://app:app@localhost:55432/calls?sslmode=disable`), not a key=value DSN.

End to end (Docker, Node 18+, `curl`, `openssl`; needs `.env` from the setup step):

```bash
scripts/e2e.sh
```

It builds and starts the stack, waits for `/readyz`, runs `simulator/sim.mjs --pack all` over seeds 1 to 5, then smoke-tests 401 / 400 / ignored / 202 / duplicate responses. The stack is left running; `E2E_DOWN=1 scripts/e2e.sh` stops it afterwards. CI (`.github/workflows/ci.yml`) runs `go vet`, both scripts, on every push and pull request.

## Deployment

Production runs on the Render free tier from [`render.yaml`](render.yaml): one Docker web service (the Go server, which also serves the embedded dashboard) and one Render Postgres database, both in region `oregon` and connected over Render's private network.

- Live dashboard: https://callcenter-7f86.onrender.com/
- Webhook: `https://callcenter-7f86.onrender.com/webhooks/calls`
- Stats: `https://callcenter-7f86.onrender.com/api/stats?run_id=<run_id>`

`render.yaml` sets `APP_ENV=production` and `WEBHOOK_AUTH_MODE=hmac`, wires `DATABASE_URL` from the database, and health-checks `/readyz`. To deploy:

1. Push this repository to GitHub, then in Render choose **New → Blueprint** and select it. Render creates the web service and the database.
2. Render generates `WEBHOOK_SECRETS`; copy it from the web service's **Environment** page. **The shared secret is sent in the submission email and is never in this repository.**
3. Add a cron-job.org job that requests `GET https://callcenter-7f86.onrender.com/healthz` every 10 minutes, so the free web service does not sleep.
4. Check it with the simulator against the live URL for two seeds: `node simulator/sim.mjs --url https://callcenter-7f86.onrender.com/webhooks/calls --secret <secret> --pack all --seed 1`, then `--seed 2`.

Render's free Postgres expires after a fixed period (check Render's current free-tier terms); it covers the 10-day review window.

## Time spent

**Time spent:** 3 hours of my active time over ~8 hours elapsed. I went well over the 2-hour time-box, deliberately aiming at the SDE4 bar (hidden checks, load test, deployment hardening).
