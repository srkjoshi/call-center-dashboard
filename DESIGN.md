# Design

Condensed from the [full spec](docs/specs/2026-12-24-call-dashboard-design.md) and updated to match what was built. Editable diagram: [`docs/architecture.excalidraw`](docs/architecture.excalidraw).

## High-level design

One Go binary and one Postgres database. Postgres is the durable event log, the dedup index and the projection store.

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
  W -->|in-process notify| HUB[Live hub<br/>coalesce 200 ms per run]
  W -->|pg_notify run_id| PG
  PG -. LISTEN run_changed .-> HUB
  HUB -->|SSE full snapshot| UI[Dashboard]
  UI -->|/api/runs · /api/config| API[Query API] --> PG
  C[Client] -->|GET /api/stats| API
```

*Before the response,* the raw body is authenticated (so an unsigned malformed body is 401, not 400), decoded strictly (NUL and lone surrogates, which Postgres cannot store, are 400) and submitted to the batcher; the handler waits for that batch's commit, at most `INGEST_ACK_TIMEOUT` (2 s, under the vendor's 3 s), so a 2xx means committed. *After it,* new events are routed by `run_id` to a shard, so a run is applied serially; the worker merges in one transaction, marks the event processed, and notifies its own hub directly and other instances through `pg_notify`.

## Low-level design

**Data model** (every key includes `run_id`): `events` (the log: payload, `received_at`, `processed_at`, `attempts`, `failed`), `calls` (one row of timestamps and attributes per call), `agents` (status, `status_at`, `status_event_id`; null status = never announced) and `runs` (`last_occurred_at` is the run's simulated "now" for waits).

**Derived status and stats.** Calls store facts (timestamps), never a state: answered and not ended is `in_progress`, neither is `waiting`, ended `abandoned` without an answer is `abandoned`; stats is a pure function of those rows. The average wait uses integer milliseconds; the SLA compares the exact duration with 20 s (20.000 s in, 20.0004 s out). `GET /api/stats` first waits up to 1 s (polling every 25 ms) while the run has accepted but unprojected events, so a read right after a 2xx sees them, then answers with what is projected.

**Merge rules** (`internal/domain`), idempotent and commutative: timestamps keep the minimum, and fields that travel with one (`from`/`queue`, `end_reason`, the call's agent) come from that earliest event; an agent's status is the one with the greatest `(occurred_at, event_id)`, keeping the known name if it has none; an agent first seen on a call is "unannounced" and not counted. A property test asserts identical rows and stats under random permutations and duplications.

**Duplicates.** `RETURNING event_id` tells the batcher which events are new (202) and which are duplicates (200; a different payload is not detected, first write wins). Only new events are projected, under `FOR UPDATE`, so the sweeper racing a worker cannot lose an update.

**Async projection commit.** The projection transaction sets `synchronous_commit` off for itself only; ingest's insert stays synchronous. This is safe because projections are derived from the durable event log: a crash that loses a projection commit also loses that event's `processed_at`, so the sweeper re-projects it. The caveat: after a database crash, state that was briefly visible can disappear until the sweeper rebuilds it, within seconds.

**Group commit.** One writer inserts up to 500 events or 5 ms worth in one statement, one fsync per batch; a full queue or a failed commit answers 503, which the vendor's retry makes safe.

**Sweeper.** It re-routes unprocessed events (full shards, crashes, failed attempts) at startup, then every second for events older than 2 s, back to back while pages of 500 are full, with a 50 ms backoff when shards are full. After 5 failed attempts an event is marked `failed`.

**Live hub and SSE.** A change schedules one snapshot load per run after 200 ms, absorbing further notifications, and each SSE client gets a full snapshot on connect and on change (latest wins), with a `: ping` every 15 s. The in-process notify keeps the dashboard live even if LISTEN never delivers; LISTEN serves other instances and, after a reconnect, triggers a refresh of every watched run.

## Trade-offs

1. **Postgres with group commit, not a broker.** A durable ack costs an fsync whatever the engine; batching keeps it at a few ms at thousands of events/s, with one free-tier dependency that is also the dedup index and query store. The cost: it scales up, not out.
2. **Commutative merges, not a state machine.** A state machine must define every out-of-order transition; min/max facts converge for any permutation by construction, and a property test checks it. The cost: contradictory vendor data is resolved by a rule, not flagged.
3. **Full snapshots over SSE, not deltas.** A run's snapshot is small, so a reconnecting client never applies a delta to stale state, without sequence numbers or replay buffers. Large runs would need versioned deltas.

## Scaling to 10,000 accounts × 5,000 events/s

- **Ingest:** `/webhooks/{account_id}/calls` with per-account secrets; stateless pods whose batcher appends to Kafka (`acks=all`, partitioned by account), about 2.5 MB/s.
- **Projection:** per-partition consumers run the same merges, deduplicating on `(account_id, event_id)`, into Postgres partitioned by account (or Citus); raw events to object storage.
- **Live fan-out:** projectors publish run changes on NATS or Redis pub/sub to SSE gateway pods grouped by `account_id/run_id`.

**Measured** (`loadtest/scale.mjs`, one instance, laptop Docker with 2 vCPUs and local Postgres, so leave a margin): 2,000 runs (99.5k events) uncapped at concurrency 128 were acked at 9.2–9.7k req/s with no 503s, and every run was correct 15–17 s after the last POST; 500 runs after 2.9 s. Projection is the limit: one transaction of several round trips per event, which is why the service is pinned to the database's region.

## What I cut, known limits, and two more days

**Cut:** Sentry and tracing, rate limiting, an AI feature, browser tests (the dashboard JS is outside the coverage gate).

**Known limits:**
- Events at the same instant that disagree (two end reasons, two answering agents) keep the first to arrive; likewise a nameless status keeps a name only if it arrives after it. The vendor contract never produces either.
- A negative wait (answered before queued) is counted as-is.
- No replay window: the vendor sends no timestamp header, so a replayed old event is only neutralised by dedup.
- Events that fail projection 5 times stay `failed`; there is no replay path.
- The dashboard token check accepts an `Authorization` header without `Bearer `, and `?token=` stays in the URL.
- `/metrics` is public.
- A failed snapshot load is not retried until the next change.
- Production is a single instance on a free tier.

**With two more days:** batched projection per shard; replay or reset of failed events; rate limiting; browser end-to-end tests for the dashboard.
