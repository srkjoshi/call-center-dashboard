# Live Call Center Dashboard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Go service that ingests signed call-center webhooks with a durable group-commit ack, projects them order-independently into Postgres, serves the stats contract, and pushes a live dashboard over SSE.

**Architecture:** The request path authenticates, validates and submits each event to a group-commit batcher, which does one `INSERT … ON CONFLICT DO NOTHING` per batch before the request is answered. Newly inserted events are routed by `hash(run_id)` to projector goroutines. Each projector applies pure, commutative merge functions inside a row-locked transaction and fires `NOTIFY`. A hub coalesces the notifications and pushes full snapshots to SSE clients. A sweeper re-queues anything left unprocessed.

**Tech Stack:** Go 1.27, `net/http`, `log/slog`, `pgx/v5`, `prometheus/client_golang`, Postgres 17, vanilla JS + EventSource, Docker Compose, GitHub Actions, Render + Neon.

**Spec:** `docs/specs/2026-12-24-call-dashboard-design.md` (read it first; section numbers below refer to it). The contract is `ASSIGNMENT.md`. The reference vendor is `simulator/sim.mjs`.

## Global Constraints

- Go module name: `callcenter`. Go 1.27. No web framework, no ORM.
- 100% statement coverage of `./internal/...`, measured with `-tags integration` (the Postgres tests need Docker). `cmd/server` is excluded. CI fails below 100.0%.
- Every test runs with `-race`.
- Never return 2xx for an event before its batch has committed.
- Authentication runs before JSON parsing. A failed auth stores nothing and returns 401.
- Every key includes `run_id`. A run that was never seen returns all-zero stats with 200.
- Waits are computed in integer milliseconds. SLA is `wait_ms <= 20000`. Rounding is `math.Round(x*10)/10`.
- Error body shape, always: `{"error":{"code":"…","message":"…","field":"…"}}` (`field` omitted when empty). Codes: `invalid_json`, `missing_field`, `invalid_field`, `unauthorized`, `method_not_allowed`, `payload_too_large`, `not_found`, `unavailable`, `internal`.
- Success bodies: `{"status":"accepted"|"duplicate"|"ignored","event_id":"…"}` with 202 / 200 / 200.
- Env vars and defaults exactly as in spec §13. Startup fails fast on an invalid config.
- Logs are JSON `slog` to stdout and never contain secrets.
- Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- The README must take ≤5 commands from clone to running, with nothing typed that isn't in it.

## Review Focus

1. **Database slow or cold (Neon wake-up) during ingest**: the request must get 503 `unavailable` within `INGEST_ACK_TIMEOUT` (2 s), never hang past the vendor's 3 s. Pinned in Task 8 (`TestHandler_AckTimeoutReturns503`).
2. **The same event delivered concurrently in different batches**: exactly one 202 and the rest 200 duplicate. Pinned in Task 6 (`TestPostgres_ConcurrentDuplicateInsert`).
3. **SSE buffered by Render's proxy**: the stream must send `Cache-Control: no-cache`, `X-Accel-Buffering: no` and flush after each message. Pinned in Task 10 (`TestSSE_HeadersAndFlush`).
4. **`occurred_at` with a non-UTC offset or no fractional seconds**: must parse and normalise to UTC, so ordering against `Z` timestamps stays correct. Pinned in Task 2 (`TestDecode_TimestampOffsets`).
5. **Server restart while a dashboard is open**: on reconnect the client must get a full snapshot first, not wait for the next change. Pinned in Task 10 (`TestSSE_SendsSnapshotOnConnect`).

---

## File Structure

```
go.mod / go.sum
cmd/server/main.go                  wiring, signal handling (no logic)
internal/config/config.go           Config, Load(getenv)
internal/event/event.go             Event, Type, Data, Decode
internal/event/validate.go          per-type validator registry
internal/event/errors.go            ValidationError, ErrUnknownType
internal/auth/auth.go               Authenticator, HMAC, Bearer, Chain, None, FromConfig
internal/httpx/errors.go            WriteError, WriteJSON
internal/httpx/middleware.go        RequestID, Recover, AccessLog, BodyLimit, Chain
internal/obs/obs.go                 NewLogger, Metrics (Prometheus collectors)
internal/domain/model.go            Call, Agent, Run, RunState, CallStatus
internal/domain/apply.go            Touched, Apply (pure merges)
internal/stats/stats.go             Stats, Compute
internal/store/store.go             interfaces EventLog, Store, Notifier
internal/store/storetest/contract.go shared contract suite for any Store
internal/store/memstore/memstore.go in-memory Store (test double, contract-tested)
internal/store/postgres/*.go        pgx adapter, migrations runner, LISTEN loop
internal/store/postgres/migrations/001_init.sql
internal/ingest/batcher.go          Batcher (group commit)
internal/ingest/handler.go          webhook handler
internal/projection/router.go       Router (shards)
internal/projection/projector.go    Projector
internal/projection/sweeper.go      Sweeper
internal/live/snapshot.go           Snapshot, BuildSnapshot
internal/live/hub.go                Hub
internal/live/sse.go                SSE handler
internal/api/api.go                 stats/runs/snapshot/health handlers, NewRouter
web/index.html, web/app.js, web/app.css, web/embed.go
scripts/coverage.sh, scripts/e2e.sh
Dockerfile, docker-compose.yml, render.yaml, .env.example, .github/workflows/ci.yml
README.md, DESIGN.md, AI_NOTES.md, transcripts/
```

---

### Task 1: Repo bootstrap + config

**Files:**
- Create: `go.mod`, `.gitignore`, `scripts/coverage.sh`, `internal/config/config.go`, `internal/config/config_test.go`

**Interfaces:**
- Produces:
```go
type Config struct {
    Port int; Env string; DatabaseURL string
    AuthMode string; Secrets, Tokens []string; DashboardToken string
    BatchMax int; BatchWait time.Duration; QueueSize int; AckTimeout time.Duration
    Shards int; SLAAlertThreshold float64; LogLevel slog.Level
}
func Load(getenv func(string) string) (Config, error)
func (c Config) IsProduction() bool
```

- [ ] **Step 1: Bootstrap.** `git init`, `go mod init callcenter`. The `.gitignore` covers `.env`, `cover.out`, `.idea/`, `.DS_Store`, `.playwright-mcp/`. Write `scripts/coverage.sh`, which runs `go test -race -tags integration -coverpkg=./internal/... -coverprofile=cover.out ./internal/...`, then `go tool cover -func=cover.out | tail -1`, and exits 1 unless the total is `100.0%`. Commit the existing `ASSIGNMENT.md`, `simulator/`, `docs/` first as `chore: import assignment and design`.

- [ ] **Step 2: Write failing tests** in `config_test.go`, using a map-backed `getenv`:
  - `TestLoad_Defaults`: only `DATABASE_URL` + `WEBHOOK_SECRETS=s1` set → Port 8080, Env "development", AuthMode "hmac", BatchMax 500, BatchWait 5ms, QueueSize 10000, AckTimeout 2s, Shards 8, SLAAlertThreshold 80, LogLevel Info.
  - `TestLoad_ListsTrimmed`: `WEBHOOK_SECRETS=" a , b ,,"` → `[]string{"a","b"}`.
  - `TestLoad_Errors` (table): missing `DATABASE_URL`; bad `PORT=abc`; `BATCH_MAX=0`; `INGEST_BATCH_WAIT=xyz`; `INGEST_ACK_TIMEOUT=3s` (must be < 3s); `PROJECTOR_SHARDS=0`; `LOG_LEVEL=loud`; `WEBHOOK_AUTH_MODE=magic`; `hmac` with no secrets; `token` with no tokens; `none` with `APP_ENV=production`. Each one → non-nil error whose message names the variable.

- [ ] **Step 3: Run** `go test ./internal/config/` → FAIL (undefined `Load`).
- [ ] **Step 4: Implement `Load`.** Collect every error with `errors.Join` so the operator sees all of them at once.
- [ ] **Step 5: Run** `go test -race ./internal/config/` → PASS; `go test -cover` → 100.0%.
- [ ] **Step 6: Commit** `feat(config): env config with fail-fast validation`.

---

### Task 2: Event decoding and validation

**Files:**
- Create: `internal/event/{event,validate,errors}.go`, `internal/event/event_test.go`

**Interfaces:**
- Produces:
```go
type Type string
const ( CallQueued Type = "call.queued"; CallRinging = "call.ringing"; CallAnswered = "call.answered"
        CallEnded = "call.ended"; AgentStatusChanged = "agent.status_changed" )
type Data struct { From, Queue, Reason, Status, Name string }
type Event struct {
    EventID, RunID string; Type Type; OccurredAt time.Time  // UTC
    CallID, AgentID string; Data Data; Raw []byte           // Raw = exact request body
    ReceivedAt time.Time  // zero after Decode; set by the Batcher at submit and by stores when reading back
}
type ValidationError struct { Code, Field, Message string }  // implements error
var ErrUnknownType = errors.New("unknown event type")
func Decode(body []byte) (Event, error)  // *ValidationError | ErrUnknownType (Event envelope filled) | nil
```

- [ ] **Step 1: Write failing tests** (table-driven, `TestDecode`). Helper `body(map[string]any)` marshals a valid `call.answered` and lets a case override or delete keys.
  - Valid case for each of the 5 types → nil error, fields populated, `OccurredAt.Location()==time.UTC`, `Raw` equal to the input bytes.
  - `invalid_json`: `{`, `[]`, `null`, `"x"`, `{"a":1} trailing`.
  - `missing_field` with the right `Field`: each of `event_id`, `run_id`, `type`, `occurred_at` absent or `""`; `call_id` on any `call.*`; `agent_id` on `call.ringing`, `call.answered`, `agent.status_changed`; `data.reason` on `call.ended`; `data.status` on `agent.status_changed`.
  - `invalid_field`: `event_id: 5`; `occurred_at: "yesterday"`; `occurred_at: 1736985127`; `data: "x"`; `data.reason: "dropped"`; `data.status: "busy"`.
  - `TestDecode_UnknownType`: `type:"call.transferred"` with a valid envelope → `errors.Is(err, ErrUnknownType)` and `ev.EventID` set. With `occurred_at` missing → `missing_field` (the envelope is checked first).
  - `TestDecode_OptionalFields`: `call.queued` without `data` → valid; `agent.status_changed` without `data.name` → valid.
  - `TestDecode_TimestampOffsets` (Review Focus 4): `2026-01-15T23:52:07Z`, `2026-01-16T05:22:07+05:30` and `2026-01-15T23:52:07.000Z` all → `Equal` the same UTC instant; `2026-01-15T23:52:07.123456Z` keeps its microseconds.
  - `TestValidationError_Error`: `Error()` returns `"<field>: <message>"`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement.** Decode into a struct with `json.RawMessage` fields so a wrong JSON type gives `invalid_field` instead of a generic error. Use `json.Decoder` + `dec.More()` to reject trailing data. Parse time with `time.Parse(time.RFC3339Nano, …)`. In `validate.go`: `var validators = map[Type]func(*Event) *ValidationError{…}` (the registry; a new type is one entry).
- [ ] **Step 4: Run** `go test -race -cover ./internal/event/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(event): strict webhook decoding with per-type validation`.

---

### Task 3: Authenticators

**Files:**
- Create: `internal/auth/auth.go`, `internal/auth/auth_test.go`

**Interfaces:**
- Produces:
```go
type Authenticator interface { Authenticate(h http.Header, body []byte) error }
var ErrUnauthorized = errors.New("unauthorized")
func NewHMAC(secrets []string) Authenticator   // header X-Signature: sha256=<hex>
func NewBearer(tokens []string) Authenticator  // header Authorization: Bearer <t>
func Chain(as ...Authenticator) Authenticator  // all must pass
func None() Authenticator
func FromConfig(mode string, secrets, tokens []string) (Authenticator, error) // "hmac"|"token"|"hmac+token"|"none"
```

- [ ] **Step 1: Write failing tests.** `sign(secret, body)` computes the expected header.
  - `TestHMAC`: valid → nil; uppercase hex → nil; second secret in the list (rotation) → nil; wrong secret, header missing, no `sha256=` prefix, non-hex, signature over a different body, empty header → `ErrUnauthorized`.
  - `TestBearer`: `Bearer t1` → nil; `bearer t1` (case-insensitive scheme) → nil; wrong token, missing, `Basic …` → `ErrUnauthorized`.
  - `TestChain`: passes only if both pass; the error comes from the first failing authenticator.
  - `TestNone`: always nil.
  - `TestFromConfig`: each mode gives the right behaviour; an unknown mode → error.
  - `TestHMAC_ConstantTime`: an assertion that the code uses `hmac.Equal`/`subtle.ConstantTimeCompare` can't be expressed as a test. Instead, state it in a code comment and check it in review.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** Precompute nothing secret-dependent per request except the MAC. Decode the hex, then `hmac.Equal`. Bearer tokens are compared with `subtle.ConstantTimeCompare`.
- [ ] **Step 4: Run** `go test -race -cover ./internal/auth/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(auth): HMAC, bearer and chained authenticators`.

---

### Task 4: HTTP helpers, middleware, observability

**Files:**
- Create: `internal/httpx/{errors,middleware}.go` + tests, `internal/obs/obs.go` + test

**Interfaces:**
- Produces:
```go
// httpx
func WriteJSON(w http.ResponseWriter, status int, v any)
func WriteError(w http.ResponseWriter, status int, code, field, message string)
type Middleware func(http.Handler) http.Handler
func Chain(h http.Handler, m ...Middleware) http.Handler       // m[0] outermost
func RequestID() Middleware        // sets X-Request-ID (reuses inbound if present), ctx value
func RequestIDFrom(ctx context.Context) string
func Recover(l *slog.Logger) Middleware      // panic → 500 internal, logged with stack
func AccessLog(l *slog.Logger, m *obs.Metrics) Middleware  // logs method, path, status, latency_ms, request_id; observes http_request_duration_seconds{route,status}
func BodyLimit(n int64) Middleware           // MaxBytesReader
func IsTooLarge(err error) bool              // *http.MaxBytesError
func SecurityHeaders() Middleware            // X-Content-Type-Options: nosniff, Referrer-Policy: no-referrer
// obs
func NewLogger(w io.Writer, level slog.Level) *slog.Logger  // JSON handler
type Metrics struct { Reg *prometheus.Registry; WebhookRequests *prometheus.CounterVec /*status,type*/
    AckLatency prometheus.Histogram; BatchSize prometheus.Histogram; BatchCommit prometheus.Histogram
    QueueDepth prometheus.Gauge; ProjectionLag prometheus.Histogram; ProjectorErrors prometheus.Counter
    EventsFailed prometheus.Counter; SSEClients prometheus.Gauge; DuplicateConflicts prometheus.Counter
    HTTPDuration *prometheus.HistogramVec /*route,status*/ }
func NewMetrics() *Metrics   // registers all on a fresh registry (+ Go/process collectors)
```

- [ ] **Step 1: Write failing tests** with `httptest`: the error JSON shape including omitting `field`; `Content-Type: application/json`; `Chain` order (record calls); `RequestID` generates one when absent and echoes an inbound one; a handler that panics → 500 body code `internal` and a log line with `"panic"`; `AccessLog` writes one JSON line with status 418 for a 418 handler and increments the histogram (`testutil.CollectAndCount`); `BodyLimit(10)` + a handler that reads → `IsTooLarge(err)` true; `SecurityHeaders` sets both headers; `NewMetrics` registers without panic and `Reg.Gather()` includes `webhook_requests_total`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** The status-capturing `ResponseWriter` must also implement `http.Flusher` (by delegating), or SSE breaks behind it.
- [ ] **Step 4: Run** `go test -race -cover ./internal/httpx/ ./internal/obs/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(httpx,obs): JSON errors, middleware chain, slog and Prometheus metrics`.

---

### Task 5: Domain merges + stats (the correctness core)

**Files:**
- Create: `internal/domain/{model,apply}.go` + `apply_test.go`, `property_test.go`; `internal/stats/stats.go` + `stats_test.go`

**Interfaces:**
- Consumes: `event.Event` (Task 2)
- Produces:
```go
// domain
type CallStatus string // "waiting","in_progress","completed","abandoned","ended_unanswered"
type Call struct { RunID, CallID string; QueuedAt, RingingAt, AnsweredAt, EndedAt *time.Time
                   EndReason, AgentID, From, Queue string }
func (c Call) Status() CallStatus
func (c Call) WaitMillis() (int64, bool)   // answered_at - queued_at; false if either nil
type Agent struct { RunID, AgentID, Name, Status string; StatusAt *time.Time; StatusEventID string }
type Run struct { RunID string; FirstEventAt, LastOccurredAt, LastReceivedAt time.Time }
type RunState struct { Run Run; Calls []Call; Agents []Agent }
type Touched struct { Run *Run; Call *Call; Agent *Agent }  // nil = not touched by this event
func Targets(ev event.Event) (call bool, agent bool)        // which rows an event touches
func Apply(t *Touched, ev event.Event)   // uses ev.ReceivedAt for Run.LastReceivedAt
// stats
type AgentCounts struct { Available int `json:"available"`; OnCall int `json:"on_call"`; Break int `json:"break"`; Offline int `json:"offline"` }
type Stats struct { TotalCalls int `json:"total_calls"`; Answered int `json:"answered"`; Abandoned int `json:"abandoned"`
    InProgress int `json:"in_progress"`; Waiting int `json:"waiting"`; AvgWaitSeconds float64 `json:"avg_wait_seconds"`
    SLAPercent float64 `json:"sla_percent"`; Agents AgentCounts `json:"agents"` }
func Compute(calls []domain.Call, agents []domain.Agent) Stats
```
`Targets`: `call.*` → call=true, agent=(AgentID != ""); `agent.status_changed` → call=false, agent=true. A store creates missing rows as zero values with keys set before calling `Apply`.

- [ ] **Step 1: Write failing merge tests** (`apply_test.go`), one per rule in spec §7:
  - `TestApply_QueuedKeepsEarliest`, `…Answered…`, `…Ended…`: applying t2 then t1 leaves t1.
  - `TestApply_EndedReasonFollowsEarliestEnd`.
  - `TestApply_RingingNeverOverridesAnsweredAgent`: answered by a2, then ringing by a1 → AgentID a2. Ringing first, then answered → a2.
  - `TestMerge_LateRingingAfterEnd`: queued, answered, ended, then ringing → `Status()==completed`.
  - `TestApply_AgentLatestWins`: statuses at t2 (on_call), then t1 (available) → on_call. Equal time with event ids `e9` vs `e10` → the lexically greater one (`e9`) wins. Name updated from the winning event only.
  - `TestApply_UnannouncedAgentCreatedWithoutStatus`: `call.answered` with agent a1, `Touched.Agent` a zero-value row → Status stays `""`.
  - `TestApply_RunClock`: `LastOccurredAt` = max, `FirstEventAt` = min of occurred_at, `LastReceivedAt` = max receivedAt.
  - `TestCall_Status` table covering the 5 rows of §7; `TestCall_WaitMillis` exact `20000` from `…:00.000Z` → `…:20.000Z`.
- [ ] **Step 2: Write the failing property test** (`property_test.go`): `TestApply_OrderAndDuplicateIndependence` builds a fixture run of ~40 events covering every outcome: completed, abandoned, in progress, waiting, ringing skipped, late ringing, an agent on break/offline, an unannounced agent, a call missing `queued`. It folds the events in order to get the reference `RunState`. Then, for 500 seeds (`rand.New(rand.NewPCG(seed, 0))`), it shuffles, duplicates 30% of events and folds again, and asserts `reflect.DeepEqual` on the sorted calls/agents and `Run.LastOccurredAt`. Fold helper: a map keyed by call/agent id, using `Targets` + `Apply`.
- [ ] **Step 3: Write failing stats tests** (`stats_test.go`), with values taken from the contract:
  - `TestStats_Empty`: `Compute(nil,nil)` → zero value (all four agent keys 0).
  - `TestStats_SLABoundary`: waits 20000, 20000, 20001, 20001, 19999, 5000 ms, all answered → `SLAPercent == 66.7` (4 of 6 are ≤ 20000 ms) and `AvgWaitSeconds == 17.5` (105001 ms / 6). These match `node simulator/sim.mjs --dry-run --check sla_boundary`.
  - `TestStats_MissingQueued`: 1 answered with no queued + 1 answered at 10 s → Answered 2, `AvgWaitSeconds` 10.0, `SLAPercent` 50.0.
  - `TestStats_Buckets`: one call per status → total 5, answered 2 (completed + in_progress), abandoned 1, in_progress 1, waiting 1; `ended_unanswered` counts only in total.
  - `TestStats_AbandonedAfterAnswerIsNotAbandoned`.
  - `TestStats_AgentsExcludeUnannounced`: statuses available, on_call, break, offline, "" → 1,1,1,1.
  - `TestStats_JSONShape`: marshal → exactly the keys in the `ASSIGNMENT.md` stats example.
- [ ] **Step 4: Run** `go test ./internal/domain/ ./internal/stats/` → FAIL.
- [ ] **Step 5: Implement** `Apply` and `Compute`. `minTime(a *time.Time, t time.Time) *time.Time` helpers; agent compare on `(occurred_at, event_id)`.
- [ ] **Step 6: Run** `go test -race -cover ./internal/domain/ ./internal/stats/` → PASS, 100.0%.
- [ ] **Step 7: Commit** `feat(domain,stats): commutative merges and contract stats`.

---

### Task 6: Store interfaces, contract suite, memstore, Postgres adapter

**Files:**
- Create: `internal/store/store.go`, `internal/store/storetest/contract.go`, `internal/store/memstore/{memstore,memstore_test}.go`, `internal/store/postgres/{postgres,migrate,listen}.go`, `internal/store/postgres/migrations/001_init.sql`, `internal/store/postgres/postgres_test.go` (`//go:build integration`)

**Interfaces:**
- Consumes: `event.Event`, `domain.*` (Tasks 2, 5)
- Produces:
```go
type EventLog interface {
    // evs have distinct EventIDs. inserted[i] reports whether evs[i] was new.
    InsertBatch(ctx context.Context, evs []event.Event) (inserted []bool, err error)
}
type Store interface {
    EventLog
    Project(ctx context.Context, ev event.Event) error             // one tx: lock rows, domain.Apply, write, mark processed
    MarkAttemptFailed(ctx context.Context, eventID string) (failed bool, err error) // attempts++, failed=true at 5
    Unprocessed(ctx context.Context, olderThan time.Duration, limit int) ([]event.Event, error) // not processed, not failed, received_at <= now-olderThan, oldest first
    RunState(ctx context.Context, runID string) (domain.RunState, error)  // unknown run → zero RunState with Run.RunID set, nil error
    ListRuns(ctx context.Context, limit int) ([]domain.Run, error)        // by LastReceivedAt desc
    Ping(ctx context.Context) error
}
type Notifier interface { Notify(ctx context.Context, runID string) error }
// storetest
func RunContract(t *testing.T, newStore func(t *testing.T) store.Store)
// postgres
func Open(ctx context.Context, url string) (*DB, error)   // pgxpool + Migrate
func (db *DB) Close()
func (db *DB) Notify(ctx context.Context, runID string) error           // NOTIFY run_changed
func (db *DB) Listen(ctx context.Context, fn func(runID string)) error // blocks; reconnects with 1s backoff until ctx done
func Migrate(ctx context.Context, pool *pgxpool.Pool) error            // embedded migrations/*.sql, schema_migrations table, advisory lock
```

- [ ] **Step 1: Write the contract suite** `RunContract` with subtests, each using a fresh store:
  - `InsertBatchReportsNewAndDuplicate`: insert [e1,e2] → [true,true]; [e2,e3] → [false,true].
  - `ProjectThenRunState`: insert + project queued/answered/ended for c1 → `RunState` has 1 call with the right times and Status completed; `Unprocessed(ctx,0,10)` is empty.
  - `ProjectIsIdempotent`: projecting the same event twice gives an equal `RunState`.
  - `UnknownRunIsEmpty`: `RunState("nope")` → no calls, no agents, nil error.
  - `RunsIsolated`: the same call_id/agent_id in run A and run B stay separate.
  - `UnprocessedOlderThan`: an event inserted now is excluded with `olderThan=time.Hour` and included with 0.
  - `MarkAttemptFailedAfterFive`: 4 calls → false, the 5th → true, then excluded from `Unprocessed`.
  - `ListRunsNewestFirst`.
- [ ] **Step 2: Write** `memstore_test.go`: `storetest.RunContract(t, func(*testing.T) store.Store { return memstore.New() })`, plus a `Ping` test. **Run** → FAIL.
- [ ] **Step 3: Implement** `store.go` interfaces and `memstore` (mutex, maps, a `clock func() time.Time` field for `received_at`). **Run** → PASS, 100.0%.
- [ ] **Step 4: Write the integration tests** `postgres_test.go`: `TestMain` connects to the compose-started Postgres via `TEST_DATABASE_URL` and fails fast if it is unset (`docker compose up -d --wait db`). Then:
  - `TestPostgres_Contract`: `RunContract` with a fresh database per test, made with `CREATE DATABASE t_<n>`.
  - `TestPostgres_ConcurrentDuplicateInsert` (Review Focus 2): 20 goroutines call `InsertBatch([e1])` → exactly one `true`.
  - `TestPostgres_ConcurrentProjectSameCall`: 10 goroutines project different events of one call → the final state equals a sequential fold.
  - `TestPostgres_NotifyListen`: `Listen` receives the runID sent by `Notify` within 2 s.
  - `TestPostgres_MigrateIdempotent`: `Migrate` twice → no error.
  - Error paths, for coverage: an `Open` with a bad URL errors; operations on a closed pool return errors; `Listen` returns when ctx is cancelled.
- [ ] **Step 5: Run** `go test -tags integration ./internal/store/postgres/` → FAIL.
- [ ] **Step 6: Implement.** `001_init.sql` is spec §7 verbatim, plus `schema_migrations(version int primary key)`. `InsertBatch`: one `INSERT … SELECT * FROM unnest($1::text[], …) ON CONFLICT (event_id) DO NOTHING RETURNING event_id`, then map the returned ids back to positions. `Project`: in a tx: upsert `runs`; for each target, `INSERT … ON CONFLICT DO NOTHING` then `SELECT … FOR UPDATE`; `domain.Apply`; `UPDATE`; `UPDATE events SET processed_at=now()`.
- [ ] **Step 7: Run** `go test -race -tags integration -cover ./internal/store/...` → PASS, 100.0%.
- [ ] **Step 8: Commit** `feat(store): event log + projection store (memory and Postgres) with contract tests`.

---

### Task 7: Group-commit batcher

**Files:**
- Create: `internal/ingest/batcher.go`, `internal/ingest/batcher_test.go`

**Interfaces:**
- Consumes: `store.EventLog` (Task 6), `obs.Metrics` (Task 4)
- Produces:
```go
type Result int
const ( Accepted Result = iota; Duplicate )
var ( ErrOverloaded = errors.New("ingest queue full"); ErrUnavailable = errors.New("event log unavailable") )
type BatcherOptions struct { MaxBatch int; MaxWait time.Duration; QueueSize int }
func NewBatcher(log store.EventLog, o BatcherOptions, m *obs.Metrics, l *slog.Logger, onCommitted func([]event.Event)) *Batcher
func (b *Batcher) Submit(ctx context.Context, ev event.Event) (Result, error) // ErrOverloaded | ctx.Err() | ErrUnavailable
func (b *Batcher) Run(ctx context.Context)   // returns once ctx is done AND the queue has been flushed
```

- [ ] **Step 1: Write failing tests** with a fake `EventLog` that records batches and can block or fail:
  - `TestBatcher_GroupsWithinMaxWait`: 50 concurrent Submits with `MaxWait=20ms` → 1 InsertBatch call, all `Accepted`.
  - `TestBatcher_SplitsAtMaxBatch`: `MaxBatch=10`, 25 submits → 3 batches, each ≤10.
  - `TestBatcher_InBatchDuplicateCollapsed`: 2 submits with the same EventID in one batch → the fake sees it once; results {Accepted, Duplicate}.
  - `TestBatcher_StoreDuplicate`: the fake returns `false` → `Duplicate`.
  - `TestBatcher_StoreErrorFailsWholeBatch`: the fake errors → every waiter gets `ErrUnavailable`; the next batch succeeds. There is no in-process retry: holding requests while retrying would eat the ack budget, and the vendor retries anyway (spec §4 updated to match).
  - `TestBatcher_Overloaded`: `QueueSize=1`, the writer blocked → the 2nd/3rd Submit returns `ErrOverloaded` immediately.
  - `TestBatcher_ContextTimeout`: a blocking fake + ctx timeout 50ms → `context.DeadlineExceeded`.
  - `TestBatcher_OnCommittedOnlyNewEvents`.
  - `TestBatcher_FlushOnShutdown`: cancel ctx with events queued → they are committed before `Run` returns.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** Requests are `{ev, reply chan result}` (buffered 1, so a writer never blocks on a waiter that gave up). Loop: block on the first item, then gather until `MaxBatch` or a `MaxWait` timer fires. Observe `BatchSize`, `BatchCommit`, `QueueDepth`.
- [ ] **Step 4: Run** `go test -race -cover ./internal/ingest/ -run Batcher` → PASS.
- [ ] **Step 5: Commit** `feat(ingest): group-commit batcher with backpressure`.

---

### Task 8: Webhook handler

**Files:**
- Create: `internal/ingest/handler.go`, `internal/ingest/handler_test.go`

**Interfaces:**
- Consumes: `auth.Authenticator`, `event.Decode`, `httpx.WriteError/WriteJSON/IsTooLarge`, `Batcher.Submit` through:
- Produces:
```go
type Submitter interface { Submit(ctx context.Context, ev event.Event) (Result, error) }
type Option func(*handler)
func WithWWWAuthenticate(v string) Option   // main passes "Bearer" when AuthMode contains "token"
func NewHandler(a auth.Authenticator, s Submitter, ackTimeout time.Duration, m *obs.Metrics, l *slog.Logger, opts ...Option) http.Handler
```

- [ ] **Step 1: Write failing contract tests**, one table `TestHandler_Contract` covering every row of spec §5 "Responses" (status + `error.code` / `status`), with a fake Submitter:
  - valid + Accepted → 202 `accepted`; Duplicate → 200 `duplicate`; unknown type → 200 `ignored` and Submit **not** called.
  - bad signature + valid body → 401 `unauthorized`, Submit not called. Bad signature + invalid JSON → 401 (auth first).
  - invalid JSON / missing field / invalid field → 400 with the matching code and `field`.
  - GET → 405 `method_not_allowed` with `Allow: POST`.
  - body > 1 MiB (with `httpx.BodyLimit(1<<20)` applied in the test) → 413 `payload_too_large`.
  - Submit → `ErrOverloaded` → 503 `unavailable` with `Retry-After: 1`; → `ErrUnavailable` → 503.
  - `TestHandler_AckTimeoutReturns503` (Review Focus 1): a Submitter that blocks until ctx is done, `ackTimeout=50ms` → 503 within 200 ms.
  - `TestHandler_WWWAuthenticate`: built with `WithWWWAuthenticate("Bearer")`, a 401 carries `WWW-Authenticate: Bearer`; without the option, no header.
  - `webhook_requests_total{status="202",type="call.answered"}` increments; a 400 logs the body truncated to 256 bytes.
  - Submit returns an unexpected error → 500 `internal`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** in this order: method → `io.ReadAll` (`IsTooLarge` → 413) → `Authenticate` → `Decode` → `context.WithTimeout(r.Context(), ackTimeout)` → `Submit`.
- [ ] **Step 4: Run** `go test -race -cover ./internal/ingest/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(ingest): webhook handler implementing the full response contract`.

---

### Task 9: Projection workers (router, projector, sweeper)

**Files:**
- Create: `internal/projection/{router,projector,sweeper}.go` + tests

**Interfaces:**
- Consumes: `store.Store`, `store.Notifier`, `obs.Metrics`
- Produces:
```go
type Processor interface { Process(ctx context.Context, ev event.Event) }
func NewRouter(shards, buffer int, p Processor) *Router
func (r *Router) Route(ev event.Event) bool          // false = shard full, dropped (sweeper recovers)
func (r *Router) RouteAll(evs []event.Event)          // used as Batcher onCommitted
func (r *Router) Run(ctx context.Context)             // one goroutine per shard; drains and returns on ctx done
func ShardFor(runID string, shards int) int           // fnv32a(runID) % shards
func NewProjector(s store.Store, n store.Notifier, m *obs.Metrics, l *slog.Logger) *Projector
func (p *Projector) Process(ctx context.Context, ev event.Event) // Project; on error MarkAttemptFailed; Notify on success; observe ProjectionLag = now - receivedAt
func NewSweeper(s store.Store, r *Router, every, olderThan time.Duration, limit int, l *slog.Logger) *Sweeper
func (s *Sweeper) Run(ctx context.Context)            // one immediate pass with olderThan=0 (startup), then every `every` with olderThan
```

- [ ] **Step 1: Write failing tests:**
  - `TestShardFor_StableAndInRange`: the same run → the same shard; 1000 ids spread across all 8.
  - `TestRouter_SameRunSequential`: a Processor recording (shard goroutine id, order) shows events of one run processed in submit order on one goroutine.
  - `TestRouter_FullShardDrops`: buffer 1, a processor blocked → `Route` returns false.
  - `TestRouter_DrainsOnShutdown`.
  - `TestProjector_SuccessNotifies` (memstore + fake Notifier) → `RunState` updated, Notify called with the runID.
  - `TestProjector_ErrorMarksAttempt`: a store wrapper whose `Project` errors → `MarkAttemptFailed` called, `ProjectorErrors` +1, and at the 5th attempt `EventsFailed` +1. Notify errors are logged, not fatal.
  - `TestSweeper_StartupPassThenPeriodic`: memstore with 3 unprocessed events → routed on startup, and a newly inserted unprocessed one is routed after `every`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** `go test -race -cover ./internal/projection/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(projection): sharded projectors with crash-recovery sweeper`.

---

### Task 10: Live snapshots, hub, SSE

**Files:**
- Create: `internal/live/{snapshot,hub,sse}.go` + tests

**Interfaces:**
- Consumes: `domain.RunState`, `stats.Compute`, `store.Store.RunState`
- Produces:
```go
type CallView struct { CallID, Status, AgentID, From string; QueuedAt, AnsweredAt, EndedAt *time.Time; WaitSeconds *float64 }
type AgentView struct { AgentID, Name, Status string /* "" → "unannounced" */; StatusAt *time.Time }
type Snapshot struct { RunID string `json:"run_id"`; RunNow time.Time `json:"run_now"`; Live bool `json:"live"`
    Stats stats.Stats `json:"stats"`; Waiting []CallView `json:"waiting"`; InProgress []CallView `json:"in_progress"`
    Agents []AgentView `json:"agents"`; Recent []CallView `json:"recent"` }  // slices never nil
func BuildSnapshot(rs domain.RunState, wallNow time.Time) Snapshot
type Loader func(ctx context.Context, runID string) (Snapshot, error)
func NewHub(load Loader, coalesce time.Duration, m *obs.Metrics, l *slog.Logger) *Hub
func (h *Hub) Notify(runID string)
func (h *Hub) Subscribe(runID string) (ch <-chan Snapshot, cancel func())  // ch buffered 1, latest wins
func (h *Hub) Run(ctx context.Context)
func NewSSEHandler(h *Hub, load Loader, ping time.Duration, l *slog.Logger) http.Handler // GET /api/runs/{run_id}/stream
```
`BuildSnapshot` rules: waiting = Status waiting, oldest first, wait = `RunNow − QueuedAt`. Recent = the 20 most recent ended calls by EndedAt desc. `Live` = `wallNow − Run.LastReceivedAt < 5s`. `RunNow` = `Run.LastOccurredAt`.

- [ ] **Step 1: Write failing tests:**
  - `TestBuildSnapshot`: a fixture → waiting ordering and wait seconds, recent capped at 20 and ordered, unannounced agent label, `Live` true at 4 s and false at 6 s, empty RunState → empty (non-nil) slices and zero stats.
  - `TestHub_CoalescesNotifications`: 50 `Notify("r")` within 10 ms with `coalesce=100ms` → the loader is called ≤2 times and the subscriber receives the final snapshot.
  - `TestHub_OnlyMatchingRun`; `TestHub_SlowSubscriberGetsLatest` (buffer 1, latest wins, no blocking); `TestHub_CancelUnsubscribes` (`SSEClients` gauge back to 0); a loader error → logged, no send.
  - `TestSSE_SendsSnapshotOnConnect` (Review Focus 5): the first frame is `event: snapshot\ndata: {…}\n\n` before any Notify.
  - `TestSSE_HeadersAndFlush` (Review Focus 3): `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`; a recorder that implements Flusher counts ≥1 flush per frame.
  - `TestSSE_PingAndClientDisconnect`: `ping=20ms` → a `: ping` comment arrives; cancelling the request ctx returns the handler.
  - A loader error on connect → 503 JSON `unavailable`; a ResponseWriter without Flusher → 500 `internal`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** `go test -race -cover ./internal/live/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(live): coalescing hub and SSE stream with snapshot-on-connect`.

---

### Task 11: Query API + router

**Files:**
- Create: `internal/api/api.go`, `internal/api/api_test.go`

**Interfaces:**
- Consumes: everything above
- Produces:
```go
type Deps struct { Store store.Store; Webhook http.Handler; Hub *live.Hub; Metrics *obs.Metrics; Log *slog.Logger
                   DashboardToken string; SLAAlertThreshold float64; Static fs.FS }
func NewRouter(d Deps) http.Handler
```
Routes: `POST /webhooks/calls` → Webhook (wrapped in `BodyLimit(1<<20)`); `GET /api/stats`; `GET /api/runs` (limit 50); `GET /api/runs/{run_id}/snapshot`; `GET /api/runs/{run_id}/stream`; `GET /api/config` → `{"sla_alert_threshold":80}`; `GET /healthz` → 200 `{"status":"ok"}`; `GET /readyz` → `Store.Ping` ok → 200, else 503 `unavailable`; `GET /metrics` → promhttp on `Metrics.Reg`; `GET /` + static files. Unknown paths → 404 `not_found` JSON. The whole mux is wrapped in `Chain(RequestID, Recover, AccessLog, SecurityHeaders)`. `DashboardToken` guard (when set) on `/`, `/api/runs*` and `/api/config`, accepting `Authorization: Bearer`, a `dash_token` cookie, or `?token=`, which sets the cookie. `/api/stats` and `/webhooks/calls` are never guarded by it.

- [ ] **Step 1: Write failing tests** with memstore: stats for an unknown run → 200 all zeros and the exact JSON keys; missing `run_id` → 400 `missing_field` field `run_id`; stats after projecting a fixture equal `stats.Compute`; a store error → 503; runs newest first; snapshot 200; readyz 200/503 (a failing store wrapper); metrics contains `webhook_requests_total`; unknown path → 404 JSON; the dashboard guard: no token → 401, `?token=` correct → 200 + `Set-Cookie`, cookie → 200, `/api/stats` open while the guard is on; `/` serves `index.html` from a `fstest.MapFS`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** `go test -race -cover ./internal/api/` → PASS, 100.0%.
- [ ] **Step 5: Commit** `feat(api): stats, runs, snapshot, health and metrics routes`.

---

### Task 12: Server wiring, container, local run, CI with simulator

**Files:**
- Create: `cmd/server/main.go`, `Dockerfile`, `docker-compose.yml`, `.env.example`, `scripts/e2e.sh`, `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: all `New*` constructors above. `main` only wires: `config.Load(os.Getenv)` → logger/metrics → `postgres.Open` → `projection.NewProjector(db, db, …)` → `Router` → `Batcher(onCommitted: router.RouteAll)` → `ingest.NewHandler` → `live.NewHub(loader)` → `go db.Listen(ctx, hub.Notify)` → `api.NewRouter` → `http.Server{ReadHeaderTimeout: 5s}`. SIGTERM/SIGINT: `srv.Shutdown(10s)`, then cancel the worker ctx, wait for Batcher → Router → Sweeper, then close the database.

- [ ] **Step 1: Write** `Dockerfile`: multi-stage, `golang:1.27` build with `CGO_ENABLED=0`, then `gcr.io/distroless/static:nonroot`, `EXPOSE 8080`. `docker-compose.yml`: `db` (postgres:17-alpine, healthcheck `pg_isready`) and `app` (build ., `env_file: .env`, `DATABASE_URL` overridden to `postgres://app:app@db:5432/calls?sslmode=disable`, `depends_on: db: condition: service_healthy`, port 8080). `.env.example`: every variable from spec §13 with its sample value, and `WEBHOOK_SECRETS=local-dev-secret`.
- [ ] **Step 2: Write** `scripts/e2e.sh`: `docker compose up -d --build`, poll `http://localhost:8080/readyz` for up to 60 s, then for seed in 1 2 3 4 5 run `node simulator/sim.mjs --url http://localhost:8080/webhooks/calls --secret local-dev-secret --pack all --seed $seed`. Fail on any non-zero exit. Then run the hidden-check smoke tests with curl: an unsigned POST → 401, an invalid body with a valid signature → 400, an unknown type → 200, a second identical POST → 200 duplicate.
- [ ] **Step 3: Run** `cp .env.example .env && scripts/e2e.sh` → expected: `10 of 10 checks passed` ×5 and all smoke assertions OK. Fix any failures before continuing, using superpowers:systematic-debugging.
- [ ] **Step 4: Write** `ci.yml`: on push/PR, steps setup-go 1.27 → `go vet ./...` → `scripts/coverage.sh` (runs `docker compose up -d --wait db` itself) → `scripts/e2e.sh`.
- [ ] **Step 5: Commit** `feat: server wiring, compose, e2e simulator runs and CI`.

---

### Task 13: Dashboard UI

**Files:**
- Create: `web/embed.go` (`//go:embed index.html app.js app.css` → `var FS embed.FS`), `web/index.html`, `web/app.js`, `web/app.css`. Modify `cmd/server/main.go` to pass `web.FS`.

Behaviour (spec §9): a run selector from `/api/runs` (polled every 5 s, defaulting to the newest run, and the choice kept in `?run=`); `EventSource('/api/runs/<id>/stream')`, re-created when the run changes; stat tiles for every stats field; a "Waiting" table (caller, wait ticking locally from `run_now` while `live`); an "Agents" list with status chips (`unannounced` greyed); "In progress"; "Recent calls" with outcome; a "Reconnecting…" badge on `onerror`, cleared on the next snapshot; an SLA banner when `stats.sla_percent < threshold` (from `/api/config`) and answered+abandoned ≥ 5. No external CDN (CSP `default-src 'self'`, set in `index.html` as a meta tag).

- [ ] **Step 1: Implement.** Render with `textContent` only: no `innerHTML` with event data (it comes from the vendor and isn't trusted).
- [ ] **Step 2: Verify in a browser:** `docker compose up -d --build`, then `node simulator/sim.mjs --url http://localhost:8080/webhooks/calls --secret local-dev-secret --check open_calls --rate 3`. Open `http://localhost:8080`, watch it update live, stop the app container for 5 s and restart it → the badge shows, then clears, and the numbers match `/api/stats`. Take a screenshot.
- [ ] **Step 3: Commit** `feat(web): live supervisor dashboard over SSE`.

---

### Task 14: Deploy + submission docs

**Files:**
- Create: `render.yaml`, `README.md`, `DESIGN.md`, `AI_NOTES.md`, `transcripts/01-claude-code.md` (export at the end)

- [ ] **Step 1: `render.yaml`**: a web service from the `Dockerfile`, free plan, health check `/readyz`, env vars `APP_ENV=production`, `DATABASE_URL` and `WEBHOOK_SECRETS` as `sync: false`. The user creates the Neon database and the Render service, and sets the secrets in the dashboard (the user does this; the secrets never go in the repo). Set up a cron-job.org GET on `https://<app>/healthz` every 10 min.
- [ ] **Step 2: Verify the deployment:** `node simulator/sim.mjs --url https://<app>/webhooks/calls --secret <secret> --pack all --seed 7` → `10 of 10 checks passed`.
- [ ] **Step 3: `README.md`**: prerequisites (Docker 24+ with Compose v2, Node 18+ for the simulator, Go 1.27 only for tests); start = `git clone …`, `cd …`, `cp .env.example .env`, `docker compose up -d --build` (4 commands); local URLs (dashboard `http://localhost:8080/`, webhook `…/webhooks/calls`, stats `…/api/stats?run_id=`, metrics `…/metrics`); the env var table naming `WEBHOOK_SECRETS`; the simulator command with `--secret local-dev-secret`; tests (`scripts/coverage.sh`, `scripts/e2e.sh`); the honest time spent. Verify by following it in a fresh clone in a temp directory.
- [ ] **Step 4: `DESIGN.md`**: spec §4 diagram, §7 data model and merges, three trade-offs (Postgres+group commit over a broker; derived status over a state machine; full snapshots over deltas on SSE), §11 scaling, and what was cut / known bugs. 1–2 pages. **`AI_NOTES.md`**: tools; two overrides from this session (for example, rejecting "ack before durable" async, and the Excalidraw browser preview hanging, replaced with a local render); one part the user wrote themselves (the user fills this in).
- [ ] **Step 5: Commit** `docs: README, DESIGN, AI notes, render blueprint`.
### Task 15: Scale load test (separate from the provided simulator)

**Goal:** demonstrate throughput AND correctness at scale: many concurrent runs, every run's /api/stats verified against its known expected answer.

**Files:**
- Create: `loadtest/scale.mjs` (Node 18+, ESM, zero dependencies)
- Modify: `README.md` (add a short "Load test" section), `DESIGN.md` (add a 2–4 line "Measured locally" note in the scaling section with the numbers you actually measured)
- Do NOT modify `simulator/sim.mjs`.

**Interfaces:**
- Consumes (read-only import): `import { build, CHECKS } from '../simulator/sim.mjs'` — `build(name, seed, runId)` returns `{ plan: [{body}], expected }`; `expected` keys: total_calls, answered, abandoned, in_progress, waiting, avg_wait_seconds, sla_percent, 'agents.available', 'agents.on_call', 'agents.break', 'agents.offline'. Importing sim.mjs must not trigger its CLI (it guards on `import.meta.url === argv[1]`).
- Produces CLI:
  `node loadtest/scale.mjs --url <webhook url> --secret <s> [--runs 500] [--concurrency 64] [--rate 0] [--seed 1] [--stats-url <url>] [--metrics-url <url>] [--timeout-ms 3000] [--settle-ms 30000] [--checks a,b,c]`
  - `--runs N`: N runs, cycling through check names (default all except `empty_run` plus a few `empty_run`s — include empty_run every 10th run); run_id = `scale-<check>-<seed>-<stamp>-<i>`; seed per run = `seed + i`.
  - Per-run event order is the plan order from build() (keeps its shuffles/dupes). Runs are interleaved round-robin (one event from each active run in turn) so many runs are in flight at once.
  - `--concurrency C`: max in-flight POSTs. `--rate R`: target total requests/s (0 = unlimited) via a simple token bucket.
  - Each POST signed exactly like sim.mjs (`x-signature: sha256=<hex HMAC of raw body>`), `content-type: application/json`, timeout `--timeout-ms`, up to 3 retries with 300/600/900 ms backoff on non-2xx/timeout (same as the vendor).
  - Metrics: wall time, requests sent (incl. retries), achieved req/s, status histogram (202, 200, 4xx, 503, 0=timeout/network), retries, ack latency p50/p95/p99/max (ms, per attempt).
  - Group commit evidence: GET `--metrics-url` (default derived: `<origin>/metrics`) before and after; parse `ingest_batch_size_sum` and `ingest_batch_size_count` → report batches and average batch size for the test window. If metrics unreachable, report "n/a".
  - Verification: after the last POST, poll `/api/stats?run_id=` for all runs (concurrency 32) until every run matches expected (counts exact; avg_wait_seconds and sla_percent within 0.5 — same tolerance as sim.mjs) or `--settle-ms` elapses. Report catch-up time (last POST → all correct) and `correct/total`; list up to 10 mismatching runs with their wrong metrics.
  - Output: human summary to stderr; full JSON report to stdout. Exit 0 iff no delivery problems and all runs correct; 1 otherwise; 2 on usage error. `--help` prints usage.
- Code quality: small functions (arg parsing, plan generation/interleave, pool+token bucket, poster with retry, percentile, metrics scrape, verifier, report). Keep it readable (~250–350 lines).

**Steps:**
- [ ] Implement `loadtest/scale.mjs`.
- [ ] `node --check loadtest/scale.mjs`; `node loadtest/scale.mjs --help` exits 0; a bad flag exits 2.
- [ ] Run against the local compose stack (`docker compose up -d --build --wait` if not running; secret `local-dev-secret`): (a) smoke `--runs 20`; (b) `--runs 500 --concurrency 64`; (c) a higher one, e.g. `--runs 2000 --concurrency 128`. All must report all runs correct. Capture the summaries in the report.
- [ ] If a run fails verification or 503s appear, investigate the root cause before changing anything; if the fix is in Go code, STOP and report DONE_WITH_CONCERNS with evidence (the controller routes Go fixes through TDD) — do not change Go code in this task.
- [ ] README "Load test" section (command + what it reports + one line of measured results) and DESIGN.md "Measured locally" note (machine-independent caveat: laptop, Docker, single instance).
- [ ] Commit: `feat(loadtest): scale load test with per-run correctness verification`.
