# Design

Condensed from the full spec, [`docs/specs/2026-12-24-call-dashboard-design.md`](docs/specs/2026-12-24-call-dashboard-design.md), and updated to match what was built. Editable diagram: [`docs/architecture.excalidraw`](docs/architecture.excalidraw) (open at excalidraw.com).

## High-level design

One Go binary and one Postgres database. Postgres is the durable event log, the dedup index, the projection store and the change bus (LISTEN/NOTIFY).

```mermaid
flowchart LR
  V[Vendor / simulator] -->|POST /webhooks/calls| MW[Middleware<br/>request id · access log · recover · 1 MiB limit]
  MW --> AU{Authenticate<br/>HMAC / bearer / both}
  AU -- bad --> R401[401, not stored]
  AU --> VA{Decode + validate}
  VA -- malformed --> R400[400, not stored]
  VA -- unknown type --> R200i[200 ignored]
  VA --> GC[Group-commit batcher<br/>1 writer · ≤5 ms or ≤500 events]
  GC -->|INSERT … ON CONFLICT DO NOTHING<br/>RETURNING event_id| PG[(Postgres<br/>events · calls · agents · runs)]
  GC -->|202 accepted / 200 duplicate / 503| V
  GC -->|new events| SH[Shard router<br/>fnv run_id mod 8]
  SW[Sweeper<br/>startup + every 1 s] --> SH
  SH --> W[Projector workers<br/>merge + upsert, FOR UPDATE, one tx]
  W --> PG
  W -->|pg_notify run_id| PG
  PG -. LISTEN run_changed .-> HUB[Live hub<br/>coalesce 200 ms per run]
  HUB -->|SSE full snapshot| UI[Dashboard]
  UI -->|/api/runs · /api/stats| API[Query API] --> PG
```

**Request path (before the response):** read the raw body, authenticate it (so an unsigned malformed body is 401, not 400), decode strictly (RFC 3339 `occurred_at`, per-type required fields and enums, and strings Postgres cannot store such as NUL or lone surrogates rejected with 400), then submit to the batcher and wait for that batch's commit, bounded by `INGEST_ACK_TIMEOUT` (2 s, under the vendor's 3 s). A 2xx is only sent after the event is committed.

**After the ack:** newly inserted events are routed by `run_id` to one of `PROJECTOR_SHARDS` workers, so one run is applied serially with no in-process locks. The worker applies the pure merge in one transaction and marks the event processed, then calls `pg_notify`. Every instance LISTENs and feeds its hub, so single and multi-instance use the same path.

## Low-level design

**Data model** (every key includes `run_id`; agent ids are only unique per run):
`events(event_id PK, run_id, type, occurred_at, call_id, agent_id, payload jsonb, received_at, processed_at, attempts, failed)`,
`calls(run_id, call_id, queued_at, ringing_at, answered_at, ended_at, end_reason, agent_id, from_number, queue)`,
`agents(run_id, agent_id, name, status, status_at, status_event_id)` (null status = never announced),
`runs(run_id, first_event_at, last_occurred_at, last_received_at)`. `last_occurred_at` is the run's simulated "now" for wait times.

**Derived call status.** Calls store facts (timestamps), never a state: answered and not ended is `in_progress`; not answered and not ended is `waiting`; not answered, ended `abandoned` is `abandoned`. Stats (`internal/stats`) is a pure function of those rows. Waits are integer milliseconds, so the 20.000 s SLA boundary is exact. A call with no `call.queued` counts in totals but has no wait.

**Merge rules** (`internal/domain`), all idempotent and commutative:
- every timestamp keeps the minimum (`queued_at`, `ringing_at`, `answered_at`, `ended_at`), and the fields that travel with it come from the same earliest event: `from`/`queue` from the earliest queued, `end_reason` from the earliest end;
- the agent on a call follows the earliest answer; before any answer, the earliest ringing. Ringing never changes status, so a ringing after the end is harmless;
- an agent's status is the one with the greatest `(occurred_at, event_id)`; an agent first seen on a call is created with null status, shown as "unannounced" and not counted;
- `runs.last_occurred_at` is the max over all events.

A property test applies random permutations and duplications of generated runs and asserts identical rows and stats.

**Duplicates and ordering.** `events.event_id` is the primary key: `INSERT … ON CONFLICT DO NOTHING RETURNING event_id` tells the batcher which events are new (202) and which are duplicates (200). Copies inside one batch are collapsed before the insert. Only new events are projected, and because the merges are commutative, arrival order does not matter. Projection rows are locked `FOR UPDATE`, so the sweeper racing a worker (or a second instance) cannot lose an update.

**Group commit** (`internal/ingest`). One writer goroutine takes up to `INGEST_BATCH_MAX` (500) events or waits `INGEST_BATCH_WAIT` (5 ms), then inserts them in one statement, which is one fsync for the whole batch. A full queue (`INGEST_QUEUE_SIZE`) returns 503 with `Retry-After: 1` at once. A failed commit fails every waiter with 503, and the vendor's retry is safe because of dedup. Metrics: `ingest_batch_size`, `ingest_batch_commit_seconds`, `ingest_queue_depth`, `webhook_ack_latency_seconds`.

**Sweeper** (`internal/projection`). It runs at startup with no age floor (crash recovery), then every second for unprocessed events older than 2 s, up to 500 per pass. It covers shard channels that were full (the router never blocks the commit path), crashes, and failed projections. After 5 failed attempts an event is marked `failed` and counted in `events_failed_total`; errors are counted in `projector_errors_total`, and lag in `projection_lag_seconds`.

**Live hub and SSE** (`internal/live`). A notification for a run schedules one snapshot load after 200 ms; more notifications in that window are absorbed, and at most one load per run is in flight (5 s timeout). Each subscriber has a buffer of one and the latest snapshot wins. Every SSE connect starts with `retry: 2000` and a full snapshot, then sends a new snapshot on change and a `: ping` every 15 s. After a reconnect, LISTEN sends a refresh-all signal because notifications may have been missed. Shutdown closes the streams so the graceful stop fits Docker's grace period.

## Trade-offs

1. **Postgres with group commit, not a message broker.** A durable ack costs one fsync and one round trip whatever the engine. Batching many requests into one transaction keeps that at a few ms and reaches thousands of events/s, with one free-tier dependency that is also the dedup index and the query store. A broker (Redis Streams, Kafka) would add a second system and free-tier limits for no correctness gain at this load. The cost is that it scales up, not out (see Scaling).
2. **Derived status with commutative merges, not a state machine.** A state machine has to define every out-of-order transition (answered before queued, ringing after ended) and still depends on arrival order. Keeping min/max facts and deriving status makes duplicates and any permutation converge by construction, and a property test can check it. The cost is that contradictory vendor data (two different end reasons) is resolved by a rule, not flagged.
3. **Full snapshots over SSE, not deltas.** A snapshot of one run is small (tens of calls, a few agents). Sending it whole on connect and on every change means a reconnecting client never applies a delta to stale state, so recovery is correct without sequence numbers or replay buffers. Coalescing to at most 5 pushes a second per run bounds the cost. At large runs this would move to deltas with a version number.

## Scaling to 10,000 accounts × 5,000 events/s

- **Tenancy:** a per-account webhook URL `/webhooks/{account_id}/calls` with per-account secrets (looked up and cached); `account_id` joins every key.
- **Ingest:** stateless Go pods behind a load balancer, same request path, but the batcher appends to Kafka/Redpanda (`acks=all`, partitioned by `account_id`) instead of Postgres. 5k events/s × ~500 B ≈ 2.5 MB/s, modest for Kafka.
- **Projection:** consumers per partition apply the same pure merges; dedup becomes a `(account_id, event_id)` key in the projection store, and commutative merges mean no global ordering is needed. Store: Postgres hash-partitioned by account (or Citus), stats kept as incremental counters per run; raw events to ClickHouse or object storage (≈216 GB/day, 7 days hot).
- **Live fan-out:** projectors publish run changes on NATS or Redis pub/sub to SSE gateway pods, which group subscribers by `account_id/run_id`.

**Measured locally** (`loadtest/scale.mjs`, one instance on a laptop, Docker with 2 CPUs, local Postgres; the numbers depend on the machine): ingest acks about 10k events/s at concurrency 128, p99 23 ms, about 90 events per group commit, with no 503s. Projection keeps up somewhere between 2k and 4k events/s: 2,000 runs at a capped 2,000 req/s were all correct 0.4 s after the last POST, and at 4,000 req/s after 4.9 s. A 10k/s burst fills the shard buffers. The overflow is left to the sweeper, which re-routes at most 500 events/s, so 2,000 runs took 135 s to become correct. They all did, so nothing was lost. Projection throughput is the first limit to raise, by batching projections and sweeping faster.

## What I cut, known limits, and two more days

**Cut:** Sentry and tracing (panics are logged with stack and counted in `http_panics_total`), per-IP rate limiting, an AI feature, browser tests for the dashboard (JS is outside the coverage gate).

**Known limits:**
- Events with the same `occurred_at` that disagree (two end reasons, two answering agents, two queued events) keep the first one to arrive, so only that case depends on order. The vendor contract never produces it.
- A negative wait (answered before queued) is counted as-is, not clamped or rejected.
- A duplicate `event_id` with a different payload is not detected: first write wins and it answers 200 duplicate. `webhook_duplicate_conflicts_total` is registered but never incremented.
- No replay window: the vendor sends no timestamp header, so a replayed old event is only neutralised by dedup.
- `postgres.Open` does not retry: if the database is not reachable at startup (for example a Neon cold start) the process exits, and the platform restarts it (`restart: unless-stopped` locally, Render restarts on exit).
- Minor review findings were deferred to a final pass, e.g. the dashboard token check accepts an `Authorization` header without the `Bearer ` prefix, `?token=` stays in the dashboard URL, and a failed snapshot load is not retried until the next change.

**With two more days:** retry with backoff in `postgres.Open`; detect conflicting duplicates by comparing payload hashes; a stats read that waits briefly for the run's unprocessed events; Playwright tests for reconnect and the SLA alert; per-IP rate limiting; load-test the group commit against Neon and tune batch size and wait; deltas with versions on SSE for large runs.
