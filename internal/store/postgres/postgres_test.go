//go:build integration

package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"callcenter/internal/domain"
	"callcenter/internal/event"
	"callcenter/internal/store"
	"callcenter/internal/store/storetest"
)

// adminURL is TEST_DATABASE_URL; tests use it only to create and drop their own databases.
var adminURL string

func TestMain(m *testing.M) {
	adminURL = os.Getenv("TEST_DATABASE_URL")
	if adminURL == "" {
		fmt.Fprintln(os.Stderr, "TEST_DATABASE_URL is required for integration tests; run docker compose up -d --wait db")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// freshURL creates an empty database, dropped at test end, and returns its URL.
func freshURL(t *testing.T) string {
	t.Helper()
	cfg, err := pgx.ParseConfig(adminURL)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.ConnectConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	name := fmt.Sprintf("t_%d", rand.Uint64())
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	u, _ := url.Parse(adminURL) // ParseConfig accepted it above
	u.Path = "/" + name
	return u.String()
}

// fresh opens (and so migrates) a new database, closed at test end.
func fresh(t *testing.T) *DB {
	t.Helper()
	db, err := Open(t.Context(), freshURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func mustDecode(t *testing.T, body string) event.Event {
	t.Helper()
	ev, err := event.Decode([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestPostgres_Contract(t *testing.T) {
	storetest.RunContract(t, func(t *testing.T) store.Store { return fresh(t) })
}

func TestPostgres_ConcurrentDuplicateInsert(t *testing.T) {
	db := fresh(t)
	e1 := mustDecode(t, `{"event_id":"e1","run_id":"r1","type":"call.queued","occurred_at":"2025-06-01T10:00:00Z","call_id":"c1"}`)
	var wg sync.WaitGroup
	var news atomic.Int64
	for range 20 {
		wg.Go(func() {
			inserted, err := db.InsertBatch(t.Context(), []event.Event{e1})
			if err != nil {
				t.Error(err)
				return
			}
			if inserted[0] {
				news.Add(1)
			}
		})
	}
	wg.Wait()
	if n := news.Load(); n != 1 {
		t.Fatalf("%d inserts reported new, want exactly 1", n)
	}
}

func TestPostgres_ConcurrentProjectSameCall(t *testing.T) {
	db := fresh(t)
	base := time.Date(2025, 6, 1, 10, 0, 0, 0, time.UTC)
	var evs []event.Event
	for i := range 10 {
		at := base.Add(time.Duration(i) * time.Second).Format(time.RFC3339)
		var body string
		switch i % 4 {
		case 0:
			body = fmt.Sprintf(`{"event_id":"e%d","run_id":"r1","type":"call.queued","occurred_at":%q,"call_id":"c1","data":{"from":"+1%d","queue":"q"}}`, i, at, i)
		case 1:
			body = fmt.Sprintf(`{"event_id":"e%d","run_id":"r1","type":"call.ringing","occurred_at":%q,"call_id":"c1","agent_id":"a%d"}`, i, at, i)
		case 2:
			body = fmt.Sprintf(`{"event_id":"e%d","run_id":"r1","type":"call.answered","occurred_at":%q,"call_id":"c1","agent_id":"a%d"}`, i, at, i)
		default:
			body = fmt.Sprintf(`{"event_id":"e%d","run_id":"r1","type":"call.ended","occurred_at":%q,"call_id":"c1","data":{"reason":"completed"}}`, i, at)
		}
		evs = append(evs, mustDecode(t, body))
	}
	if _, err := db.InsertBatch(t.Context(), evs); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for _, ev := range evs {
		wg.Go(func() {
			if err := db.Project(t.Context(), ev); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	got, err := db.RunState(t.Context(), "r1")
	if err != nil {
		t.Fatal(err)
	}

	// Sequential fold of the same events with the pure merges.
	want := domain.RunState{Run: domain.Run{RunID: "r1"}, Calls: []domain.Call{{RunID: "r1", CallID: "c1"}}}
	agents := map[string]*domain.Agent{}
	for _, ev := range evs {
		tch := domain.Touched{Run: &want.Run, Call: &want.Calls[0]}
		if ev.AgentID != "" {
			if agents[ev.AgentID] == nil {
				agents[ev.AgentID] = &domain.Agent{RunID: "r1", AgentID: ev.AgentID}
			}
			tch.Agent = agents[ev.AgentID]
		}
		domain.Apply(&tch, ev)
	}
	for _, id := range slices.Sorted(maps.Keys(agents)) {
		want.Agents = append(want.Agents, *agents[id])
	}
	// received_at comes from the database clock; compare everything else.
	want.Run.LastReceivedAt = got.Run.LastReceivedAt
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent projection diverged:\n got %+v\nwant %+v", got, want)
	}
}

// listen runs db.Listen in the background and returns the received run ids.
func listen(t *testing.T, db *DB) (<-chan string, context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(t.Context())
	got := make(chan string, 10)
	done := make(chan error, 1)
	go func() { done <- db.Listen(ctx, func(runID string) { got <- runID }) }()
	t.Cleanup(cancel)
	return got, cancel, done
}

// expect waits up to 3 s (the 1 s backoff plus a reconnect) for the next run id.
func expect(t *testing.T, got <-chan string, want string) {
	t.Helper()
	select {
	case r := <-got:
		if r != want {
			t.Fatalf("got %q, want %q", r, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("no notification %q within 3s", want)
	}
}

func notify(t *testing.T, db *DB, runID string) {
	t.Helper()
	if err := db.Notify(t.Context(), runID); err != nil {
		t.Fatal(err)
	}
}

func TestPostgres_NotifyListen(t *testing.T) {
	db := fresh(t)
	got, cancel, done := listen(t, db)
	expect(t, got, "") // refresh-all once LISTEN is registered, before any run id
	notify(t, db, "run-42")
	expect(t, got, "run-42")

	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("Listen returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Listen did not return after cancel")
	}
}

// syncBuffer is a bytes.Buffer safe for the logger and the test to share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestPostgres_ListenReconnects(t *testing.T) {
	logs := &syncBuffer{}
	db, err := Open(t.Context(), freshURL(t), WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	got, _, _ := listen(t, db)
	expect(t, got, "")

	// Kill this database's listening backend; Listen must reconnect after its
	// 1 s backoff and signal refresh-all again.
	if _, err := db.pool.Exec(t.Context(),
		`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE query = 'LISTEN run_changed' AND datname = current_database() AND pid <> pg_backend_pid()`); err != nil {
		t.Fatal(err)
	}
	expect(t, got, "")
	notify(t, db, "r1")
	expect(t, got, "r1")

	var rec struct{ Level, Msg, Err string }
	line, _, _ := strings.Cut(logs.String(), "\n")
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		t.Fatalf("log %q: %v", logs.String(), err)
	}
	if rec.Level != "WARN" || rec.Msg != "listen: reconnecting" || rec.Err == "" {
		t.Fatalf("reconnect log = %+v, want WARN listen: reconnecting with err", rec)
	}
}

func TestPostgres_MigrateIdempotent(t *testing.T) {
	db := fresh(t) // Open migrated once
	if err := Migrate(t.Context(), db.pool); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.pool.QueryRow(t.Context(), "SELECT count(*) FROM schema_migrations").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("schema_migrations has %d rows, want 1", n)
	}
}

// connectLogs decodes the "db connect retry" records in logs.
func connectLogs(t *testing.T, logs string) []map[string]any {
	t.Helper()
	var recs []map[string]any
	for line := range strings.Lines(logs) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log %q: %v", line, err)
		}
		if rec["msg"] == "db connect retry" {
			recs = append(recs, rec)
		}
	}
	return recs
}

func TestPostgres_OpenBadURLFailsImmediately(t *testing.T) {
	logs := &syncBuffer{}
	start := time.Now()
	_, err := Open(t.Context(), "not a url ://", WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))
	if err == nil {
		t.Fatal("bad URL: want error")
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("bad URL took %v; want no retry", d)
	}
	if logs.String() != "" {
		t.Fatalf("bad URL logged retries: %s", logs)
	}
}

func TestPostgres_OpenRetriesUntilConnectTimeout(t *testing.T) {
	const password = "s3cret-pw"
	logs := &syncBuffer{}
	start := time.Now()
	_, err := Open(t.Context(), "postgres://u:"+password+"@127.0.0.1:1/db?sslmode=disable&connect_timeout=1",
		WithLogger(slog.New(slog.NewJSONHandler(logs, nil))), WithConnectTimeout(time.Second))
	d := time.Since(start)
	if err == nil {
		t.Fatal("unreachable server: want error")
	}
	if d < 900*time.Millisecond || d > 2*time.Second {
		t.Fatalf("gave up after %v, want about 1s", d)
	}
	recs := connectLogs(t, logs.String())
	// Attempts at 0, 250 ms and 750 ms (backoff 250, 500, ...) fit in 1 s.
	if len(recs) < 2 {
		t.Fatalf("logged %d retries, want >= 2: %s", len(recs), logs)
	}
	for i, rec := range recs {
		if rec["level"] != "WARN" || rec["attempt"] != float64(i+1) || rec["err"] == "" {
			t.Fatalf("retry log %d = %v, want WARN with attempt %d and err", i, rec, i+1)
		}
	}
	if strings.Contains(logs.String(), password) || strings.Contains(err.Error(), password) {
		t.Fatalf("password leaked: err=%v logs=%s", err, logs)
	}
}

func TestPostgres_OpenStopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := Open(ctx, "postgres://u:p@127.0.0.1:1/db?sslmode=disable&connect_timeout=1"); err == nil {
		t.Fatal("unreachable server: want error")
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Open ignored its context for %v", d)
	}
}

func TestPostgres_OpenSucceedsFirstTry(t *testing.T) {
	logs := &syncBuffer{}
	db, err := Open(t.Context(), freshURL(t), WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if logs.String() != "" {
		t.Fatalf("first-try connect logged: %s", logs)
	}
}

func TestPostgres_ClosedPoolErrors(t *testing.T) {
	db := fresh(t)
	db.Close()
	ctx := t.Context()
	ev := mustDecode(t, `{"event_id":"e1","run_id":"r1","type":"call.queued","occurred_at":"2025-06-01T10:00:00Z","call_id":"c1"}`)
	_, insErr := db.InsertBatch(ctx, []event.Event{ev})
	_, markErr := db.MarkAttemptFailed(ctx, "e1")
	_, unpErr := db.Unprocessed(ctx, 0, 10)
	_, stErr := db.RunState(ctx, "r1")
	_, lsErr := db.ListRuns(ctx, 10)
	for name, err := range map[string]error{
		"InsertBatch": insErr, "Project": db.Project(ctx, ev), "MarkAttemptFailed": markErr,
		"Unprocessed": unpErr, "RunState": stErr, "ListRuns": lsErr, "Ping": db.Ping(ctx),
		"Notify": db.Notify(ctx, "r1"), "Migrate": Migrate(ctx, db.pool),
	} {
		if err == nil {
			t.Errorf("%s on a closed pool: want error", name)
		}
	}

	lctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	if err := db.Listen(lctx, func(string) {}); err != context.DeadlineExceeded {
		t.Errorf("Listen on a closed pool returned %v, want DeadlineExceeded", err)
	}
}

func TestPostgres_ProjectFailsMidTransaction(t *testing.T) {
	db := fresh(t)
	if _, err := db.pool.Exec(t.Context(), "DROP TABLE agents"); err != nil {
		t.Fatal(err)
	}
	ev := mustDecode(t, `{"event_id":"e1","run_id":"r1","type":"agent.status_changed","occurred_at":"2025-06-01T10:00:00Z","agent_id":"a1","data":{"status":"available"}}`)
	if _, err := db.InsertBatch(t.Context(), []event.Event{ev}); err != nil {
		t.Fatal(err)
	}
	if err := db.Project(t.Context(), ev); err == nil {
		t.Fatal("Project with a missing table: want error")
	}
	// The failed transaction rolled back: no run row, event still unprocessed.
	runs, err := db.ListRuns(t.Context(), 10)
	if err != nil || len(runs) != 0 {
		t.Fatalf("runs after rollback: %v, %v", runs, err)
	}
	evs, err := db.Unprocessed(t.Context(), 0, 10)
	if err != nil || len(evs) != 1 {
		t.Fatalf("unprocessed after rollback: %v, %v", evs, err)
	}
}

func TestPostgres_SubMicrosecondTimesAreIdempotent(t *testing.T) {
	db := fresh(t)
	ev := mustDecode(t, `{"event_id":"e1","run_id":"r1","type":"call.queued","occurred_at":"2025-06-01T10:00:00.0000009Z","call_id":"c1","data":{"from":"+1"}}`)
	if _, err := db.InsertBatch(t.Context(), []event.Event{ev}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := db.Project(t.Context(), ev); err != nil {
			t.Fatal(err)
		}
	}
	st, err := db.RunState(t.Context(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2025, 6, 1, 10, 0, 0, 0, time.UTC); !st.Calls[0].QueuedAt.Equal(want) {
		t.Fatalf("queued_at %v, want %v (truncated to µs)", st.Calls[0].QueuedAt, want)
	}
}

func TestPostgres_MigrateFailureRollsBack(t *testing.T) {
	db := fresh(t)
	// Forget that 001 ran: re-applying it fails on the existing tables.
	if _, err := db.pool.Exec(t.Context(), "DELETE FROM schema_migrations"); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(t.Context(), db.pool); err == nil {
		t.Fatal("re-applying 001: want error")
	}
	var n int
	if err := db.pool.QueryRow(t.Context(), "SELECT count(*) FROM schema_migrations").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("failed migration was recorded (%d rows)", n)
	}
}

func TestPostgres_SurrogatePairRoundTrips(t *testing.T) {
	db := fresh(t)
	ev := mustDecode(t, `{"event_id":"e1","run_id":"r1","type":"agent.status_changed","occurred_at":"2025-06-01T10:00:00Z",`+
		`"agent_id":"a1","data":{"status":"available","name":"Ann \ud83d\ude00"}}`)
	if _, err := db.InsertBatch(t.Context(), []event.Event{ev}); err != nil {
		t.Fatal(err)
	}
	evs, err := db.Unprocessed(t.Context(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Data.Name != "Ann \U0001F600" {
		t.Fatalf("round trip: got %+v", evs)
	}
}

// TestPostgres_ProjectCommitsAsync observes synchronous_commit from inside the
// statements themselves: triggers on events record the setting when ingest
// inserts a row and when Project marks it processed.
func TestPostgres_ProjectCommitsAsync(t *testing.T) {
	db := fresh(t)
	ctx := t.Context()
	if _, err := db.pool.Exec(ctx, `
		CREATE TABLE sync_seen (op text, setting text);
		CREATE FUNCTION record_sync() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO sync_seen VALUES (TG_OP, current_setting('synchronous_commit'));
			RETURN NEW;
		END $$;
		CREATE TRIGGER record_sync AFTER INSERT OR UPDATE OF processed_at ON events
			FOR EACH ROW EXECUTE FUNCTION record_sync();`); err != nil {
		t.Fatal(err)
	}
	const n = 20
	for i := range n {
		ev := mustDecode(t, fmt.Sprintf(`{"event_id":"e%d","run_id":"r1","type":"call.queued","occurred_at":"2025-06-01T10:00:00Z","call_id":"c%d"}`, i, i))
		if _, err := db.InsertBatch(ctx, []event.Event{ev}); err != nil {
			t.Fatal(err)
		}
		if err := db.Project(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	rows, _ := db.pool.Query(ctx, `SELECT op || '=' || setting, count(*)::int FROM sync_seen GROUP BY 1`)
	got, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
		var k string
		var c int
		err := r.Scan(&k, &c)
		return fmt.Sprintf("%s x%d", k, c), err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if want := []string{fmt.Sprintf("INSERT=on x%d", n), fmt.Sprintf("UPDATE=off x%d", n)}; !slices.Equal(got, want) {
		t.Fatalf("synchronous_commit seen %v, want %v (ingest sync, projection async)", got, want)
	}

	// set_config(..., is_local) ends with the transaction: every pooled connection is back on.
	var conns []*pgxpool.Conn
	defer func() {
		for _, c := range conns {
			c.Release()
		}
	}()
	for range db.pool.Stat().TotalConns() {
		c, err := db.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		var setting string
		if err := c.QueryRow(ctx, "SHOW synchronous_commit").Scan(&setting); err != nil {
			t.Fatal(err)
		}
		if setting != "on" {
			t.Fatalf("pooled connection has synchronous_commit=%s after Project, want on", setting)
		}
	}
}
