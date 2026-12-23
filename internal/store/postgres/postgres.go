// Package postgres is the store.Store on PostgreSQL: the events table is the
// deduplicating log, and calls/agents/runs hold the projection (spec §7).
package postgres

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"callcenter/internal/domain"
	"callcenter/internal/event"
	"callcenter/internal/store"
)

var (
	_ store.Store    = (*DB)(nil)
	_ store.Notifier = (*DB)(nil)
)

// DB is a migrated connection pool.
type DB struct {
	pool *pgxpool.Pool
	log  *slog.Logger

	connectTimeout time.Duration // Open's total retry budget
}

// Open's retry schedule: the first wait, doubled after each failed attempt
// up to the cap, within a total budget (WithConnectTimeout).
const (
	connectBackoff        = 250 * time.Millisecond
	connectBackoffMax     = 5 * time.Second
	defaultConnectTimeout = 60 * time.Second
)

// Option configures Open.
type Option func(*DB)

// WithLogger sets the logger for background work such as Listen; by default
// nothing is logged.
func WithLogger(l *slog.Logger) Option { return func(db *DB) { db.log = l } }

// WithConnectTimeout sets how long Open keeps retrying an unreachable or
// failing database in total; the default is 60 s.
func WithConnectTimeout(d time.Duration) Option { return func(db *DB) { db.connectTimeout = d } }

// Open connects to url and applies migrations. A database that is down or
// still waking up is retried with exponential backoff (250 ms doubling to
// 5 s, each failure logged at WARN) until the connect timeout or ctx ends;
// an invalid url fails at once.
func Open(ctx context.Context, url string, opts ...Option) (*DB, error) {
	db := &DB{log: slog.New(slog.DiscardHandler), connectTimeout: defaultConnectTimeout}
	for _, opt := range opts {
		opt(db)
	}
	// Creating the pool only parses and validates the config; it dials lazily.
	pool, err := newPool(ctx, url)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, db.connectTimeout)
	defer cancel()
	wait := connectBackoff
	for attempt := 1; ; attempt++ {
		err := pool.Ping(ctx)
		if err == nil {
			err = Migrate(ctx, pool)
		}
		if err == nil {
			db.pool = pool
			return db, nil
		}
		// pgx errors name host, user and database but never the password.
		db.log.Warn("db connect retry", "attempt", attempt, "err", err)
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			pool.Close()
			return nil, err
		case <-t.C:
		}
		wait = min(2*wait, connectBackoffMax)
	}
}

func newPool(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.AfterConnect = scanTimesInUTC
	return pgxpool.NewWithConfig(ctx, cfg)
}

// scanTimesInUTC makes timestamptz values scan as UTC, matching event.Decode.
func scanTimesInUTC(_ context.Context, conn *pgx.Conn) error {
	conn.TypeMap().RegisterType(&pgtype.Type{
		Name: "timestamptz", OID: pgtype.TimestamptzOID,
		Codec: &pgtype.TimestamptzCodec{ScanLocation: time.UTC},
	})
	return nil
}

// Close closes the pool.
func (db *DB) Close() { db.pool.Close() }

// Ping checks that the database is reachable.
func (db *DB) Ping(ctx context.Context) error { return db.pool.Ping(ctx) }

// InsertBatch implements store.EventLog in one statement. Postgres keeps
// microseconds, so times are truncated to that precision.
func (db *DB) InsertBatch(ctx context.Context, evs []event.Event) ([]bool, error) {
	n := len(evs)
	ids, runs, types, calls, agents, payloads := make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n)
	occurred, received := make([]time.Time, n), make([]*time.Time, n)
	pos := make(map[string]int, n)
	for i, ev := range evs {
		ids[i], runs[i], types[i], calls[i], agents[i], payloads[i] = ev.EventID, ev.RunID, string(ev.Type), ev.CallID, ev.AgentID, string(ev.Raw)
		occurred[i] = ev.OccurredAt.Truncate(time.Microsecond)
		if !ev.ReceivedAt.IsZero() {
			r := ev.ReceivedAt.Truncate(time.Microsecond)
			received[i] = &r
		}
		pos[ev.EventID] = i
	}
	rows, _ := db.pool.Query(ctx, `
		INSERT INTO events (event_id, run_id, type, occurred_at, call_id, agent_id, payload, received_at)
		SELECT id, run, typ, occ, nullif(call, ''), nullif(agent, ''), payload::jsonb, coalesce(recv, now())
		FROM unnest($1::text[], $2::text[], $3::text[], $4::timestamptz[], $5::text[], $6::text[], $7::text[], $8::timestamptz[])
			AS b(id, run, typ, occ, call, agent, payload, recv)
		ON CONFLICT (event_id) DO NOTHING
		RETURNING event_id`,
		ids, runs, types, occurred, calls, agents, payloads, received)
	newIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	inserted := make([]bool, n)
	for _, id := range newIDs {
		inserted[pos[id]] = true
	}
	return inserted, nil
}

// Project implements store.Store: in one transaction it locks the event's
// run, call and agent rows (always in that order, so concurrent projections
// can't deadlock), merges with domain.Apply, writes them back and marks the
// event processed.
func (db *DB) Project(ctx context.Context, ev event.Event) error {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // a no-op after Commit

	s := &step{ctx: ctx, q: tx}
	// Async commit for this transaction only (set_config's is_local ends it
	// with the transaction; ingest's InsertBatch stays synchronous), folded
	// into the first statement to save a round trip. Safe because the
	// projection is derived from the durable event log: a crash that loses
	// this commit also loses the event's processed_at, so the sweeper
	// re-projects it.
	ev.OccurredAt = ev.OccurredAt.Truncate(time.Microsecond)
	var asyncCommit string
	s.row(`SELECT set_config('synchronous_commit', 'off', true),
		coalesce((SELECT received_at FROM events WHERE event_id = $1), now())`, []any{ev.EventID}, &asyncCommit, &ev.ReceivedAt)

	var rr runRow
	s.exec(`INSERT INTO runs (run_id) VALUES ($1) ON CONFLICT DO NOTHING`, ev.RunID)
	s.row(`SELECT `+runCols+` FROM runs WHERE run_id = $1 FOR UPDATE`, []any{ev.RunID}, rr.fields()...)

	var t domain.Touched
	hasCall, hasAgent := domain.Targets(ev)
	if hasCall {
		t.Call = &domain.Call{}
		s.exec(`INSERT INTO calls (run_id, call_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, ev.RunID, ev.CallID)
		s.row(`SELECT `+callCols+` FROM calls WHERE run_id = $1 AND call_id = $2 FOR UPDATE`,
			[]any{ev.RunID, ev.CallID}, callFields(t.Call)...)
	}
	if hasAgent {
		t.Agent = &domain.Agent{}
		s.exec(`INSERT INTO agents (run_id, agent_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, ev.RunID, ev.AgentID)
		s.row(`SELECT `+agentCols+` FROM agents WHERE run_id = $1 AND agent_id = $2 FOR UPDATE`,
			[]any{ev.RunID, ev.AgentID}, agentFields(t.Agent)...)
	}
	run := rr.toRun()
	t.Run = &run

	domain.Apply(&t, ev)

	s.exec(`UPDATE runs SET first_event_at = $2, last_occurred_at = $3, last_received_at = $4 WHERE run_id = $1`,
		run.RunID, run.FirstEventAt, run.LastOccurredAt, run.LastReceivedAt)
	if c := t.Call; hasCall {
		s.exec(`UPDATE calls SET queued_at = $3, ringing_at = $4, answered_at = $5, ended_at = $6,
			end_reason = nullif($7, ''), agent_id = nullif($8, ''), from_number = nullif($9, ''), queue = nullif($10, '')
			WHERE run_id = $1 AND call_id = $2`,
			c.RunID, c.CallID, c.QueuedAt, c.RingingAt, c.AnsweredAt, c.EndedAt, c.EndReason, c.AgentID, c.From, c.Queue)
	}
	if a := t.Agent; hasAgent {
		s.exec(`UPDATE agents SET name = nullif($3, ''), status = nullif($4, ''), status_at = $5, status_event_id = nullif($6, '')
			WHERE run_id = $1 AND agent_id = $2`,
			a.RunID, a.AgentID, a.Name, a.Status, a.StatusAt, a.StatusEventID)
	}
	s.exec(`UPDATE events SET processed_at = now() WHERE event_id = $1`, ev.EventID)
	if s.err != nil {
		return s.err
	}
	return tx.Commit(ctx)
}

// MarkAttemptFailed implements store.Store.
func (db *DB) MarkAttemptFailed(ctx context.Context, eventID string) (bool, error) {
	var failed bool
	err := db.pool.QueryRow(ctx, `
		UPDATE events SET attempts = attempts + 1, failed = attempts + 1 >= $2
		WHERE event_id = $1 RETURNING failed`, eventID, store.MaxAttempts).Scan(&failed)
	if errors.Is(err, pgx.ErrNoRows) {
		err = store.ErrNotFound
	}
	return failed, err
}

// Unprocessed implements store.Store. Events are rebuilt from their stored body.
func (db *DB) Unprocessed(ctx context.Context, olderThan time.Duration, limit int) ([]event.Event, error) {
	rows, _ := db.pool.Query(ctx, `
		SELECT payload, received_at FROM events
		WHERE processed_at IS NULL AND NOT failed AND received_at <= now() - $1 * interval '1 microsecond'
		ORDER BY received_at, event_id
		LIMIT $2`, olderThan.Microseconds(), limit)
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (event.Event, error) {
		var payload []byte
		var received time.Time
		scanErr := row.Scan(&payload, &received)
		ev, err := event.Decode(payload)
		ev.ReceivedAt = received
		return ev, errors.Join(scanErr, err)
	})
}

// Pending implements store.Store.
func (db *DB) Pending(ctx context.Context, runID string) (bool, error) {
	var pending bool
	err := db.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM events
		WHERE run_id = $1 AND processed_at IS NULL AND NOT failed)`, runID).Scan(&pending)
	return pending, err
}

// RunState implements store.Store from one consistent snapshot.
func (db *DB) RunState(ctx context.Context, runID string) (domain.RunState, error) {
	tx, err := db.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return domain.RunState{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // read-only; nothing to commit

	s := &step{ctx: ctx, q: tx}
	runs := collect(s, scanRun, `SELECT `+runCols+` FROM runs WHERE run_id = $1`, runID)
	st := domain.RunState{
		Run:    domain.Run{RunID: runID},
		Calls:  collect(s, scanCall, `SELECT `+callCols+` FROM calls WHERE run_id = $1 ORDER BY call_id`, runID),
		Agents: collect(s, scanAgent, `SELECT `+agentCols+` FROM agents WHERE run_id = $1 ORDER BY agent_id`, runID),
	}
	if len(runs) == 1 {
		st.Run = runs[0]
	}
	return st, s.err
}

// ListRuns implements store.Store.
func (db *DB) ListRuns(ctx context.Context, limit int) ([]domain.Run, error) {
	rows, _ := db.pool.Query(ctx, `SELECT `+runCols+` FROM runs ORDER BY last_received_at DESC, run_id LIMIT $1`, limit)
	return pgx.CollectRows(rows, scanRun)
}

// --- row mapping ---

const (
	runCols  = `run_id, first_event_at, last_occurred_at, last_received_at`
	callCols = `run_id, call_id, queued_at, ringing_at, answered_at, ended_at,
		coalesce(end_reason, ''), coalesce(agent_id, ''), coalesce(from_number, ''), coalesce(queue, '')`
	agentCols = `run_id, agent_id, coalesce(name, ''), coalesce(status, ''), status_at, coalesce(status_event_id, '')`
)

// runRow scans runCols; the times are NULL on a row just created by Project.
type runRow struct {
	id                    string
	first, occurred, recv *time.Time
}

func (r *runRow) fields() []any { return []any{&r.id, &r.first, &r.occurred, &r.recv} }

func (r *runRow) toRun() domain.Run {
	return domain.Run{RunID: r.id, FirstEventAt: val(r.first), LastOccurredAt: val(r.occurred), LastReceivedAt: val(r.recv)}
}

func val(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

func scanRun(row pgx.CollectableRow) (domain.Run, error) {
	var r runRow
	err := row.Scan(r.fields()...)
	return r.toRun(), err
}

func callFields(c *domain.Call) []any {
	return []any{&c.RunID, &c.CallID, &c.QueuedAt, &c.RingingAt, &c.AnsweredAt, &c.EndedAt, &c.EndReason, &c.AgentID, &c.From, &c.Queue}
}

func scanCall(row pgx.CollectableRow) (domain.Call, error) {
	var c domain.Call
	err := row.Scan(callFields(&c)...)
	return c, err
}

func agentFields(a *domain.Agent) []any {
	return []any{&a.RunID, &a.AgentID, &a.Name, &a.Status, &a.StatusAt, &a.StatusEventID}
}

func scanAgent(row pgx.CollectableRow) (domain.Agent, error) {
	var a domain.Agent
	err := row.Scan(agentFields(&a)...)
	return a, err
}

// --- error-carrying statement sequence ---

type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// step runs a sequence of statements in a transaction, keeping the first
// error and skipping everything after it; the caller checks err once.
type step struct {
	ctx context.Context
	q   querier
	err error
}

func (s *step) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

func (s *step) exec(sql string, args ...any) {
	if s.err == nil {
		_, s.err = s.q.Exec(s.ctx, sql, args...)
	}
}

func (s *step) row(sql string, args []any, dest ...any) {
	if s.err == nil {
		s.err = s.q.QueryRow(s.ctx, sql, args...).Scan(dest...)
	}
}

func collect[T any](s *step, scan pgx.RowToFunc[T], sql string, args ...any) []T {
	var out []T
	if s.err == nil {
		rows, _ := s.q.Query(s.ctx, sql, args...) // a Query error surfaces from CollectRows
		out, s.err = pgx.CollectRows(rows, scan)
	}
	return out
}
