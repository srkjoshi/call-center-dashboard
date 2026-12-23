# Live call center dashboard: design

Status: **approved** · 2026-12-24
Diagram: [`docs/architecture.excalidraw`](../architecture.excalidraw) (open at excalidraw.com → Open). A Mermaid copy is below so it renders on GitHub.

## 1. Intent

A telephony vendor (the simulator, `simulator/sim.mjs`) POSTs signed webhook events about calls and agents. We ingest them and show a supervisor what is happening right now. The target is the SDE4 bar in `ASSIGNMENT.md`: every `clean` and `messy` check, nearly all hidden checks, a production-grade service, and a design that scales to 10,000 customer accounts at 5,000 events/s.

### Goals
- Follow the webhook and stats contracts exactly, including every rule in "Details that matter".
- Be correct under duplicates, out-of-order, late events, missing events and forged requests.
- Make ingestion fast: verify, validate, save durably, acknowledge. Do all processing after the ack.
- Push dashboard updates in real time, and have the dashboard recover correctly after a lost connection.
- Use test-driven development, with 100% unit-test statement coverage enforced in CI.
- Support configurable authentication (HMAC signature, bearer token, or both), structured logs and metrics.

### Non-goals
- User accounts or login for supervisors (the dashboard can optionally be protected with a token).
- Historical analytics beyond a run selector.
- Running more than one instance on the free tier. The design supports it, but we deploy one.

### Anti-goals (would be a failure even if it "works")
- Returning 2xx for an event that was never saved durably.
- Results that depend on the order events arrive in.
- A README that doesn't work on a clean machine.

### Constraints
- Free tiers only. Local runs need no account (Docker Compose).
- The simulator times out after 3 s, retries 3 times with 300/600/900 ms backoff, and reads stats 1.5 s after the last event. Processing lag must stay well under 1.5 s.
- Time-box: 2 h nominal. This scope will exceed it, and the real time goes in the README.

## 2. Approaches considered

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | **Postgres as event log + projection store, group commit, in-process sharded workers** | One dependency handles durable log, dedup, queries and notify. Scales up rather than out. | **Chosen** |
| B | Redis Streams queue + Postgres | Faster append and a real consumer group, but two systems. Upstash free-tier request limits could run out. | Rejected for the build |
| C | Kafka / Redpanda / NATS JetStream + database | Right at 5k events/s × 10k accounts. No dependable free hosting for 10 days. | Described in §10 as the scale path |
| D | Embedded SQLite / Pebble (write-optimised, no network) | Fastest writes, but free hosts have no persistent disk, so acked events are lost on redeploy. | Rejected |

Why group commit and not a "faster" engine: a durable ack always costs one fsync plus one round trip. Cassandra is fast by default only because it syncs its commit log every 10 s, so it acks before data is on disk. Batching many requests into one transaction keeps latency low (a few ms), lets throughput reach thousands of events/s, and never acks an event that isn't on disk.

## 3. Stack (builder's calls, stated)

- **Go 1.27**, standard `net/http` (1.22+ routing patterns), `log/slog` JSON logs.
- **Postgres 17** through `pgx/v5` (`pgxpool`). Migrations embedded and applied at startup (`golang-migrate` or a tiny embedded runner; builder's choice).
- **Prometheus** client (`/metrics`).
- **Dashboard**: one static HTML + vanilla JS page embedded with `embed`. No build step, so the README stays at ≤5 commands.
- **Realtime**: Server-Sent Events (SSE). They are one-directional (all we need), work through proxies, and reconnect automatically.
- **Local**: `docker compose up` (app + Postgres).
- **Production** (decided): Render free web service + Neon free Postgres. An external pinger (cron-job.org, free) hits `/healthz` every 10 min so Render doesn't sleep. The simulator's retry window is only about 14 s, and a Render cold start is longer.

## 4. Architecture

```mermaid
flowchart LR
  V[Vendor / simulator] -->|POST /webhooks/calls| MW[Middleware chain<br/>request id · logging · metrics · body limit · recover]
  MW --> AU{Authenticator<br/>HMAC / bearer / chain}
  AU -- bad --> R401[401]
  AU --> VA{Decode + validate}
  VA -- bad --> R400[400]
  VA -- unknown type --> R200i[200 ignored]
  VA --> GC[Group-commit batcher<br/>channel → 1 writer goroutine<br/>≤5 ms or ≤500 events]
  GC -->|INSERT … ON CONFLICT DO NOTHING<br/>RETURNING event_id| PG[(Postgres<br/>events · calls · agents · runs)]
  GC -->|202 new / 200 duplicate / 503 overloaded| V
  GC -->|new events| SH[Shard router<br/>hash run_id → N channels]
  SH --> W1[Projector worker 1]
  SH --> WN[Projector worker N]
  SW[Sweeper<br/>startup + every 1 s<br/>unprocessed events] --> SH
  W1 & WN -->|merge + upsert in tx<br/>mark processed| PG
  W1 & WN -->|run changed| HUB[Live hub<br/>coalesce per run 200 ms]
  PG -. LISTEN/NOTIFY for multi-instance .-> HUB
  HUB -->|SSE snapshot| UI[Dashboard browser]
  UI -->|GET /api/stats, /api/runs, /api/runs/:id/snapshot| API[Query API] --> PG
```

### Request path (synchronous, before the response)
1. **Middleware** (decorator chain): request id, `recover` → 500, structured access log, latency histogram, `http.MaxBytesReader` (1 MiB → 413).
2. **Read the raw body**: the signature is computed over the exact bytes.
3. **Authenticate** (strategy, §6). A failure returns 401 and nothing is stored. Authentication runs *before* parsing, so an unsigned malformed body gets 401, not 400.
4. **Decode + validate** (§5). Malformed → 400 with a precise error. Unknown `type` → 200 `{"status":"ignored"}`, not stored.
5. **Submit to the batcher** and wait for that batch's commit, bounded by `INGEST_ACK_TIMEOUT` (default 2 s, under the vendor's 3 s).
6. **Respond**: 202 `accepted` (new) or 200 `duplicate` (event_id already stored). Two copies of one event in the *same* batch are collapsed before the insert: the first waiter gets 202, the rest get 200 duplicate. Concurrent copies in different batches are resolved by the primary key.

### After the ack (asynchronous)
7. The batcher hands newly inserted events to the **shard router**: `fnv(run_id) % N` → a buffered channel per worker. One run always maps to one worker, so a run's events are applied one at a time with no in-process locks.
8. The **projector worker** loads the affected call/agent rows with `SELECT … FOR UPDATE` (so a second instance, or the sweeper racing a worker, can't lose an update), applies the **pure merge function** (§7), upserts, and marks the event `processed_at`, all in one transaction. Merges are idempotent and commutative, so re-applying an event after a crash, or applying events in any order, gives the same state.
9. The worker notifies the **live hub** with the `run_id`. The hub coalesces notifications per run (at most one push per 200 ms), builds a snapshot and pushes it to that run's SSE subscribers.
10. The **sweeper** re-queues events with `processed_at IS NULL` at startup and every second. This covers a full shard channel (the router never blocks the request path; it drops the event and lets the sweeper pick it up) and crash recovery.

### Failure handling
| Situation | Behaviour |
|---|---|
| Batcher input channel full | 503 + `Retry-After: 1` immediately (backpressure; the vendor retries, and dedup makes that safe) |
| Commit not done within ack timeout | 503 (the event may or may not be stored; a retry is safe either way) |
| Postgres unreachable | 503 on ingest and stats; `/readyz` fails. A failed batch fails all its waiters at once (no in-process retry that would eat the ack budget); the vendor's retry is the retry, and dedup makes it safe |
| Projector error on one event | Logged with event_id, counted, left unprocessed; the sweeper retries with backoff; after 5 attempts it is marked `failed` and alerted on via a metric |
| Panic in a handler | 500, logged with stack, process keeps running |
| SIGTERM | Stop accepting, flush the batcher, drain workers (10 s budget), close the pool |

## 5. Webhook contract details

### Validation (all failures → 400)
Common, always required: `event_id`, `run_id`, `type` as non-empty strings, and `occurred_at` as a string parseable as RFC 3339 (any offset, normalised to UTC, sub-second precision kept).

Per type, through a **registry** that maps type → validator + merge function (adding a type means adding one entry):

| Type | Required |
|---|---|
| `call.queued` | `call_id` (`data.from`, `data.queue` optional and stored if present; the doc lists them, but the stats don't need them, and rejecting a real call over a missing caller id is worse) |
| `call.ringing` | `call_id`, `agent_id` |
| `call.answered` | `call_id`, `agent_id` |
| `call.ended` | `call_id`, `data.reason` ∈ {`completed`, `abandoned`} |
| `agent.status_changed` | `agent_id`, `data.status` ∈ {`available`, `on_call`, `break`, `offline`}; `data.name` optional |

Builder's call, flagged: `data.from`/`data.queue` are optional. An unknown `data.reason` or `data.status` value is treated as malformed (400), not "unknown type".

### Responses
All JSON. Errors use one shape:
```json
{ "error": { "code": "invalid_field", "message": "occurred_at: not an RFC 3339 timestamp", "field": "occurred_at" } }
```

| Status | When | `code` |
|---|---|---|
| 202 | New event stored | body `{"status":"accepted","event_id":…}` |
| 200 | Duplicate `event_id` | body `{"status":"duplicate",…}` |
| 200 | Unknown `type` (authenticated, valid envelope) | body `{"status":"ignored",…}` |
| 400 | Invalid JSON / not an object | `invalid_json` |
| 400 | Missing required field | `missing_field` |
| 400 | Wrong type / bad enum / bad timestamp | `invalid_field` |
| 401 | Missing or wrong signature/token | `unauthorized` (+ `WWW-Authenticate: Bearer` in token mode) |
| 405 | Wrong method | `method_not_allowed` (+ `Allow`) |
| 413 | Body > 1 MiB | `payload_too_large` |
| 503 | Overloaded / database down / ack timeout | `unavailable` (+ `Retry-After`) |
| 500 | Bug | `internal` (no internals leaked) |

The 401 body never says *which* check failed (signature vs token), but the server log does.

A duplicate `event_id` with a **different** payload is still a 200 duplicate (first write wins). We log a warning and increment `webhook_duplicate_conflicts_total`, because it signals a vendor bug or a replay attack.

## 6. Security

- **Authenticator strategy** interface `Authenticate(r *http.Request, body []byte) error`, chosen by `WEBHOOK_AUTH_MODE`:
  - `hmac` (default): `X-Signature: sha256=<hex>`, HMAC-SHA256 of the raw body, compared with `hmac.Equal` (constant time). The `sha256=` prefix is required; hex is case-insensitive.
  - `token`: `Authorization: Bearer <token>`, constant-time compare.
  - `hmac+token`: both must pass (a chain/composite authenticator).
  - `none`: allowed only when `APP_ENV=development`; startup fails otherwise.
- **Secret rotation**: `WEBHOOK_SECRETS` is a comma-separated list, and any one matching passes. Same for `WEBHOOK_TOKENS`.
- **Fail closed**: startup fails if the selected mode has no secret.
- **Replay**: the vendor sends no timestamp header, so replays of the *same* event are neutralised by dedup. Forged *new* events need the secret. Noted in "known limits".
- **Read side**: `/api/stats` stays unauthenticated because the simulator calls it without credentials. Optional `DASHBOARD_TOKEN` protects the dashboard, `/api/runs` and the SSE stream.
- **SQL**: parameterised queries only. **Headers**: `X-Content-Type-Options`, a strict CSP on the dashboard. Secrets are never logged. Request bodies are logged only truncated, and only on 400.
- **Container**: distroless/static image, non-root user.

## 7. Data model and state handling

### Tables
```sql
events (
  event_id     text primary key,          -- dedup is enforced here
  run_id       text not null,
  type         text not null,
  occurred_at  timestamptz not null,
  call_id      text, agent_id text,
  payload      jsonb not null,             -- the raw body, for replay/audit
  received_at  timestamptz not null default now(),
  processed_at timestamptz, attempts int not null default 0, failed bool not null default false
);
create index on events (received_at) where processed_at is null and not failed;
create index on events (run_id);

calls (
  run_id text, call_id text,
  queued_at   timestamptz,   answered_at timestamptz, ended_at timestamptz,
  end_reason  text,          agent_id text,  ringing_at timestamptz,
  from_number text, queue text,
  primary key (run_id, call_id)
);

agents (
  run_id text, agent_id text, name text,
  status text, status_at timestamptz, status_event_id text,   -- null status = never announced
  primary key (run_id, agent_id)
);

runs (
  run_id text primary key,
  first_event_at timestamptz, last_occurred_at timestamptz,   -- "now" for the run's clock
  last_received_at timestamptz
);
```
Every key includes `run_id`, so runs are fully isolated (agent ids are only unique within a run).

### Merge rules (pure functions, the core of correctness)
Each event contributes *facts*. A call's status is **derived** from facts, never stored as a state machine, so arrival order can't matter.

- `call.queued` → `queued_at = min(existing, occurred_at)`; set `from`/`queue` if empty.
- `call.ringing` → `ringing_at = min(...)`; `agent_id` set only if empty. It **never changes status**, so a late ringing after the call has ended is harmless (`late_after_end`).
- `call.answered` → `answered_at = min(...)`; `agent_id = this agent` (an answer outranks a ringing).
- `call.ended` → `ended_at = min(...)`, `end_reason` from the same event.
- `agent.status_changed` → replace `(status, status_at, status_event_id)` only if `(occurred_at, event_id)` > the stored pair. That is "latest occurred_at wins", with a deterministic tie-break on `event_id` (builder's call; the contract doesn't define ties).
- `call.answered`/`call.ringing` carrying an `agent_id` we've never seen create an agent row with **null status**. It shows on the dashboard as "unannounced" and is excluded from `agents` counts (`unannounced_agent`).
- Every event → `runs.last_occurred_at = max(...)`.

`min`/`max` are idempotent and commutative, so duplicates and any permutation converge to one state. The unit tests check this with property tests: random permutations and duplications of generated runs give identical projections and identical stats.

### Derived call status
| Facts | Status |
|---|---|
| answered, not ended | `in_progress` |
| answered, ended | `completed` (counts as answered) |
| not answered, ended, reason `abandoned` | `abandoned` |
| not answered, ended, reason `completed` | `ended_unanswered` (total only; the contract defines no bucket for it) |
| not answered, not ended | `waiting` |

## 8. Stats (`GET /api/stats?run_id=`)

`ComputeStats(calls, agents)` is a pure function over the run's projection rows (unit-tested to 100%):

- `total_calls` = rows in `calls` for the run (a call that only ever sent `call.ended` still counts).
- `answered` = `answered_at` not null. `abandoned` = not answered ∧ ended ∧ reason `abandoned`.
- `in_progress` = answered ∧ not ended. `waiting` = not answered ∧ not ended.
- Wait = `answered_at − queued_at`, computed in **integer milliseconds** (no float drift at the 20.000 s boundary). Only for answered calls with `queued_at`. `avg_wait_seconds` = mean/1000, rounded to 1 decimal; 0 if there are none.
- `sla_percent` = 100 × count(wait ≤ 20000 ms) / (answered + abandoned), 1 decimal; 0 if the denominator is 0. Answered calls with no `queued_at` sit in the denominator but never in the numerator.
- `agents` = counts by status over agents with non-null status. All four keys are always present.
- Rounding: half away from zero to 1 decimal (`math.Round(x*10)/10`), the same as the simulator.
- Missing `run_id` → 400 `missing_field`. Unknown run → 200 with all zeros.

Consistency: stats read the projection, and the simulator waits 1.5 s, so projector lag must stay under 1.5 s. A `projection_lag_seconds` metric tracks it. (Option if it ever drifts: stats first wait up to 500 ms for the run's unprocessed events to drain.)

## 9. Dashboard and realtime

- `GET /` → dashboard. A run selector lists runs from `/api/runs` (most recent first) and defaults to the latest active one.
- `GET /api/runs/{run_id}/stream` (SSE): on connect it sends the **full snapshot** (stats, waiting calls with `queued_at`, agents, the last 20 ended calls, `run_now`). After that it sends a new snapshot whenever the run changes, plus a `: ping` comment every 15 s so proxies don't drop an idle connection.
- **Recovery after a lost connection**: `EventSource` reconnects by itself. Every connect starts with a full snapshot, so the client never applies deltas onto stale state. That makes recovery correct by construction. The UI shows a "reconnecting…" badge while it's disconnected.
- **Wait times**: `run_now − queued_at` on the run's simulated clock (the contract rule). Between pushes the client advances `run_now` locally only while the run is live (an event arrived in the last 5 s of wall time). It freezes when the run stops, so finished runs don't show waits that keep growing.
- **SLA alert** (extension): a banner when `sla_percent` < `SLA_ALERT_THRESHOLD` (default 80) once at least 5 calls have been offered.
- **Multi-instance fan-out**: projector workers `NOTIFY run_changed, '<run_id>'`; every instance `LISTEN`s and feeds its hub. On the single free instance it's the same code path.

## 10. Observability

- **Logs**: `slog` JSON to stdout with `request_id`, `run_id`, `event_id`, `type`, `status`, `latency_ms`. Auth failures are logged at warn with the remote IP and no secret material.
- **Metrics** (`/metrics`, Prometheus): `webhook_requests_total{status,type}`, `webhook_ack_latency_seconds` (histogram), `batch_size`, `batch_commit_seconds`, `ingest_queue_depth`, `projection_lag_seconds`, `projector_errors_total`, `events_failed_total`, `sse_clients`, `webhook_duplicate_conflicts_total`.
- **Health**: `/healthz` (process alive), `/readyz` (database ping + migrations applied).
- Error tracking (Sentry) is cut. A panic is logged with its stack trace and counted.

## 11. Scaling to 10,000 accounts × 5,000 events/s (written up in DESIGN.md)

- **Tenancy**: a per-account webhook URL `/webhooks/{account_id}/calls` with per-account secrets (looked up and cached). `account_id` joins every key.
- **Ingest tier**: stateless Go pods behind a load balancer. The same request path, but the batcher appends to **Kafka/Redpanda** (topic partitioned by `account_id`, `acks=all`) instead of Postgres. 5k events/s is modest for Kafka. Partitioning keeps per-account order locality and lets projectors scale horizontally.
- **Dedup at scale**: an idempotency key per `(account_id, event_id)` in the projection store's primary key (a Postgres partitioned table or ScyllaDB), so duplicates are dropped when a projector upserts. Commutative merges mean no global ordering is needed.
- **Projection store**: Postgres hash-partitioned by account (or Citus). Stats are kept as incremental counters per run instead of being recomputed per request, and raw events go to a column store (ClickHouse) for history.
- **Live fan-out**: Redis pub/sub or NATS between projectors and SSE gateway pods, with subscribers grouped by `account_id/run_id`.
- **Back-of-envelope**: 5k events/s × ~500 B ≈ 2.5 MB/s ingest, about 216 GB/day of raw events, which needs a retention policy (7 days hot, then object storage).

## 12. Testing

- **TDD**: each behaviour starts as a failing test. Simulator check names map to named tests (`TestStats_SLABoundary`, `TestMerge_LateRingingAfterEnd`, …).
- **Unit, 100% statement coverage** of every package except `cmd/server` (which stays a few lines of wiring). CI enforces it with `go test -coverprofile` plus a script that fails below 100%. Decided: `main` is excluded because covering it tests the wiring, not behaviour; the e2e test covers it.
- Storage sits behind interfaces (`EventLog`, `ProjectionStore`, `Notifier`), so the handler, batcher, projector and hub are unit-tested against in-memory fakes. The Postgres adapter is tested with **integration tests** against a real Postgres started with `docker compose up -d --wait db` (via `TEST_DATABASE_URL`, build tag `integration`). These count towards coverage in CI, where Docker is available.
- **Property tests**: random permutations and duplications of generated runs → identical stats (§7).
- **Contract tests**: a table of status code × body for every row of the §5 response table.
- **E2E in CI** (GitHub Actions): `docker compose up`, then `node simulator/sim.mjs --pack all` against several seeds. The job fails on any failing check.
- **Race detector** on all tests (`-race`).

## 13. Configuration (`.env.example`)

| Variable | Sample | Meaning |
|---|---|---|
| `PORT` | `8080` | HTTP port |
| `APP_ENV` | `development` | `development` / `production` |
| `DATABASE_URL` | `postgres://app:app@localhost:5432/calls?sslmode=disable` | Postgres DSN |
| `WEBHOOK_AUTH_MODE` | `hmac` | `hmac` / `token` / `hmac+token` / `none` (dev only) |
| `WEBHOOK_SECRETS` | `change-me` | **The webhook HMAC secret(s)**, comma-separated |
| `WEBHOOK_TOKENS` | | Bearer token(s) for `token` mode |
| `DASHBOARD_TOKEN` | | Optional; protects dashboard + stream |
| `INGEST_BATCH_MAX` | `500` | Events per group commit |
| `INGEST_BATCH_WAIT` | `5ms` | Max wait before a commit |
| `INGEST_QUEUE_SIZE` | `10000` | Batcher channel capacity (backpressure point) |
| `INGEST_ACK_TIMEOUT` | `2s` | Give up and 503 before the vendor's 3 s |
| `PROJECTOR_SHARDS` | `8` | Worker goroutines |
| `SLA_ALERT_THRESHOLD` | `80` | Dashboard alert threshold (%) |
| `LOG_LEVEL` | `info` | slog level |

## 14. Package layout and patterns

```
cmd/server/main.go          wiring only
internal/config             env parsing + validation (fail fast)
internal/event              Event type, decode, validator registry   (Registry)
internal/auth               Authenticator: HMAC, Bearer, Chain, None (Strategy, Composite)
internal/ingest             HTTP handler, Batcher (group commit)     (Producer/consumer)
internal/projection         pure merge funcs, derived status, Projector workers, Sweeper, ShardRouter
internal/stats              ComputeStats (pure)
internal/live               Hub, SSE handler                         (Observer / pub-sub)
internal/store              interfaces; store/postgres adapter, migrations   (Repository, Adapter)
internal/httpx              middleware, JSON errors                  (Decorator chain)
internal/obs                logger + metrics
web/                        dashboard (embedded)
```
SOLID in practice: handlers depend on interfaces, not on pgx (dependency inversion). Each package has one reason to change. New event types and auth modes are added without editing existing code (open/closed, through the registry and strategies).

## 15. Cut / later
- Sentry, OpenTelemetry tracing, and an AI feature (candidate if time allows: a "what just happened" summary of the last N minutes of a run).
- Rate limiting per source IP (cheap to add as middleware; noted).
- A replay-window check (needs a vendor timestamp header).

## 16. Left to the builder
Migration library choice, exact SQL, the dashboard's visual styling, the SSE snapshot JSON shape (beyond the fields listed), and the shard count default.
