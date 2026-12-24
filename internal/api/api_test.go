package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"callcenter/internal/auth"
	"callcenter/internal/domain"
	"callcenter/internal/event"
	"callcenter/internal/ingest"
	"callcenter/internal/live"
	"callcenter/internal/obs"
	"callcenter/internal/stats"
	"callcenter/internal/store"
	"callcenter/internal/store/memstore"
)

const indexHTML = "<!doctype html><title>dash</title>"

var staticFS = fstest.MapFS{
	"index.html": {Data: []byte(indexHTML)},
	"app.js":     {Data: []byte("console.log(1)")},
}

// failingStore wraps a memstore and fails every read with err.
type failingStore struct {
	*memstore.Store
	err error
}

func (f failingStore) RunState(context.Context, string) (domain.RunState, error) {
	return domain.RunState{}, f.err
}
func (f failingStore) ListRuns(context.Context, int) ([]domain.Run, error) { return nil, f.err }
func (f failingStore) Ping(context.Context) error                          { return f.err }

type fakeSubmitter struct{ calls int }

func (f *fakeSubmitter) Submit(context.Context, event.Event) (ingest.Result, error) {
	f.calls++
	return ingest.Accepted, nil
}

type fixture struct {
	deps Deps
	logs *bytes.Buffer
}

func newFixture(st store.Store) *fixture {
	logs := &bytes.Buffer{}
	l := slog.New(slog.NewJSONHandler(logs, nil))
	m := obs.NewMetrics()
	hub := live.NewHub(live.StoreLoader(st.RunState, time.Now), 10*time.Millisecond, m, l)
	return &fixture{logs: logs, deps: Deps{
		Store:             st,
		Webhook:           ingest.NewHandler(auth.NewHMAC([]string{"secret"}), &fakeSubmitter{}, time.Second, m, l),
		Hub:               hub,
		Metrics:           m,
		Log:               l,
		SLAAlertThreshold: 80,
		Static:            staticFS,
	}}
}

func (f *fixture) do(t *testing.T, r *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	NewRouter(f.deps).ServeHTTP(w, r)
	return w
}

func get(t *testing.T, f *fixture, target string) *httptest.ResponseRecorder {
	t.Helper()
	return f.do(t, httptest.NewRequest(http.MethodGet, target, nil))
}

type errBody struct {
	Error struct{ Code, Message, Field string } `json:"error"`
}

func decodeErr(t *testing.T, w *httptest.ResponseRecorder) errBody {
	t.Helper()
	var b errBody
	if err := json.Unmarshal(w.Body.Bytes(), &b); err != nil {
		t.Fatalf("error body %q: %v", w.Body.String(), err)
	}
	return b
}

func wantErr(t *testing.T, w *httptest.ResponseRecorder, status int, code, field, msg string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status = %d, want %d; body %s", w.Code, status, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	b := decodeErr(t, w)
	if b.Error.Code != code || b.Error.Field != field || (msg != "" && b.Error.Message != msg) {
		t.Errorf("error = %+v, want code %q field %q message %q", b.Error, code, field, msg)
	}
}

func ts(sec int) time.Time { return time.Date(2026, 12, 24, 10, 0, sec, 0, time.UTC) }

func project(t *testing.T, st *memstore.Store, evs ...event.Event) {
	t.Helper()
	if _, err := st.InsertBatch(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
	for _, ev := range evs {
		if err := st.Project(context.Background(), ev); err != nil {
			t.Fatal(err)
		}
	}
}

func fixtureEvents(run string) []event.Event {
	return []event.Event{
		{EventID: run + "-1", RunID: run, Type: event.CallQueued, OccurredAt: ts(0), CallID: "c1", Data: event.Data{From: "+1", Queue: "q"}},
		{EventID: run + "-2", RunID: run, Type: event.CallAnswered, OccurredAt: ts(15), CallID: "c1", AgentID: "a1"},
		{EventID: run + "-3", RunID: run, Type: event.CallQueued, OccurredAt: ts(1), CallID: "c2"},
		{EventID: run + "-4", RunID: run, Type: event.CallAnswered, OccurredAt: ts(31), CallID: "c2", AgentID: "a2"},
		{EventID: run + "-5", RunID: run, Type: event.CallEnded, OccurredAt: ts(40), CallID: "c2", Data: event.Data{Reason: "completed"}},
		{EventID: run + "-6", RunID: run, Type: event.CallQueued, OccurredAt: ts(2), CallID: "c3"},
		{EventID: run + "-7", RunID: run, Type: event.CallEnded, OccurredAt: ts(9), CallID: "c3", Data: event.Data{Reason: "abandoned"}},
		{EventID: run + "-8", RunID: run, Type: event.CallQueued, OccurredAt: ts(3), CallID: "c4"},
		{EventID: run + "-9", RunID: run, Type: event.AgentStatusChanged, OccurredAt: ts(4), AgentID: "a1", Data: event.Data{Status: "on_call", Name: "Ann"}},
		{EventID: run + "-10", RunID: run, Type: event.AgentStatusChanged, OccurredAt: ts(5), AgentID: "a3", Data: event.Data{Status: "break"}},
	}
}

func TestStats_UnknownRunAllZerosExactKeys(t *testing.T) {
	f := newFixture(memstore.New())
	w := get(t, f, "/api/stats?run_id=never-seen")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	if cc := w.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q", cc)
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"total_calls": 0.0, "answered": 0.0, "abandoned": 0.0, "in_progress": 0.0, "waiting": 0.0,
		"avg_wait_seconds": 0.0, "sla_percent": 0.0,
		"agents": map[string]any{"available": 0.0, "on_call": 0.0, "break": 0.0, "offline": 0.0},
	}
	gb, _ := json.Marshal(got)
	wb, _ := json.Marshal(want)
	if !bytes.Equal(gb, wb) {
		t.Errorf("body = %s, want %s", gb, wb)
	}
}

func TestStats_MissingRunID(t *testing.T) {
	f := newFixture(memstore.New())
	wantErr(t, get(t, f, "/api/stats"), http.StatusBadRequest, "missing_field", "run_id", "")
}

func TestStats_MatchesCompute(t *testing.T) {
	st := memstore.New()
	project(t, st, fixtureEvents("r1")...)
	rs, err := st.RunState(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	want := stats.Compute(rs.Calls, rs.Agents)
	if want.TotalCalls != 4 || want.Abandoned != 1 || want.Agents.OnCall != 1 {
		t.Fatalf("fixture sanity: %+v", want)
	}

	f := newFixture(st)
	w := get(t, f, "/api/stats?run_id=r1")
	var got stats.Stats
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("stats = %+v, want %+v", got, want)
	}
}

func statsOf(t *testing.T, w *httptest.ResponseRecorder) stats.Stats {
	t.Helper()
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d; body %s", w.Code, w.Body.String())
	}
	var got stats.Stats
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestStats_WaitsForPendingProjection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := memstore.New()
		evs := fixtureEvents("r1")
		project(t, st, evs[:4]...)
		if _, err := st.InsertBatch(t.Context(), evs[4:]); err != nil {
			t.Fatal(err)
		}
		var projector sync.WaitGroup
		defer projector.Wait()
		projector.Go(func() {
			time.Sleep(100 * time.Millisecond)
			for _, ev := range evs[4:] {
				_ = st.Project(context.Background(), ev)
			}
		})
		start := time.Now()
		got := statsOf(t, get(t, newFixture(st), "/api/stats?run_id=r1"))
		if waited := time.Since(start); waited < 100*time.Millisecond || waited > 150*time.Millisecond {
			t.Errorf("waited %v, want just after the 100ms projection", waited)
		}
		if got.TotalCalls != 4 || got.Abandoned != 1 || got.Agents.OnCall != 1 {
			t.Errorf("stats = %+v, want the fully projected run", got)
		}
	})
}

func TestStats_PendingTimeoutAnswersCurrentState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := memstore.New()
		evs := fixtureEvents("r1")
		project(t, st, evs[:4]...)
		if _, err := st.InsertBatch(t.Context(), evs[4:]); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		got := statsOf(t, get(t, newFixture(st), "/api/stats?run_id=r1"))
		if waited := time.Since(start); waited < time.Second || waited > time.Second+50*time.Millisecond {
			t.Errorf("waited %v, want about 1s", waited)
		}
		if got.TotalCalls != 2 || got.Answered != 2 {
			t.Errorf("stats = %+v, want the state projected so far", got)
		}
	})
}

func TestStats_PendingStopsWhenRequestEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := memstore.New()
		if _, err := st.InsertBatch(t.Context(), fixtureEvents("r1")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(200*time.Millisecond, cancel)
		f := newFixture(st)
		start := time.Now()
		w := f.do(t, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/stats?run_id=r1", nil))
		if waited := time.Since(start); waited > 250*time.Millisecond {
			t.Errorf("waited %v after the request ended", waited)
		}
		if w.Code != http.StatusOK {
			t.Errorf("status = %d, want 200 with the current state", w.Code)
		}
	})
}

// pendingFailsStore fails only Pending.
type pendingFailsStore struct{ *memstore.Store }

func (pendingFailsStore) Pending(context.Context, string) (bool, error) {
	return false, errors.New("pending broke")
}

func TestStats_PendingErrorIs503(t *testing.T) {
	f := newFixture(pendingFailsStore{memstore.New()})
	wantErr(t, get(t, f, "/api/stats?run_id=r1"), http.StatusServiceUnavailable, "unavailable", "", "")
	if !strings.Contains(f.logs.String(), "pending broke") {
		t.Errorf("store error not logged: %s", f.logs.String())
	}
}

func TestReadEndpoints_StoreErrorIs503(t *testing.T) {
	f := newFixture(failingStore{memstore.New(), errors.New("db down")})
	for _, target := range []string{"/api/stats?run_id=r1", "/api/runs", "/api/runs/r1/snapshot"} {
		t.Run(target, func(t *testing.T) {
			f.logs.Reset()
			wantErr(t, get(t, f, target), http.StatusServiceUnavailable, "unavailable", "", "temporarily unavailable, retry")
			if !strings.Contains(f.logs.String(), "db down") {
				t.Errorf("store error not logged: %s", f.logs.String())
			}
		})
	}
}

func TestRuns_NewestFirst(t *testing.T) {
	st := memstore.New()
	for i, run := range []string{"old", "new", "mid"} {
		ev := event.Event{EventID: run, RunID: run, Type: event.CallQueued, OccurredAt: ts(i), CallID: "c",
			ReceivedAt: map[string]time.Time{"old": ts(1), "mid": ts(2), "new": ts(3)}[run]}
		project(t, st, ev)
	}
	f := newFixture(st)
	w := get(t, f, "/api/runs")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	var got []map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range got {
		ids = append(ids, r["run_id"])
	}
	if !slices.Equal(ids, []string{"new", "mid", "old"}) {
		t.Errorf("order = %v", ids)
	}
	if got[0]["last_received_at"] != ts(3).Format(time.RFC3339) || got[0]["first_event_at"] != ts(1).Format(time.RFC3339) ||
		got[0]["last_occurred_at"] != ts(1).Format(time.RFC3339) {
		t.Errorf("times = %v", got[0])
	}
}

func TestRuns_EmptyIsArray(t *testing.T) {
	f := newFixture(memstore.New())
	w := get(t, f, "/api/runs")
	if body := strings.TrimSpace(w.Body.String()); body != "[]" {
		t.Errorf("body = %q, want []", body)
	}
}

func TestRuns_Limit50(t *testing.T) {
	st := memstore.New()
	for i := range 60 {
		id := "r" + string(rune('A'+i%26)) + string(rune('a'+i/26))
		project(t, st, event.Event{EventID: id, RunID: id, Type: event.CallQueued, OccurredAt: ts(0), CallID: "c"})
	}
	var got []json.RawMessage
	if err := json.Unmarshal(get(t, newFixture(st), "/api/runs").Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 50 {
		t.Errorf("len = %d, want 50", len(got))
	}
}

func TestSnapshot(t *testing.T) {
	st := memstore.New()
	project(t, st, fixtureEvents("r1")...)
	w := get(t, newFixture(st), "/api/runs/r1/snapshot")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", w.Code, w.Body.String())
	}
	var snap live.Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.RunID != "r1" || snap.Stats.TotalCalls != 4 || len(snap.Waiting) != 1 {
		t.Errorf("snapshot = %+v", snap)
	}
}

func TestStream(t *testing.T) {
	st := memstore.New()
	project(t, st, fixtureEvents("r1")...)
	srv := httptest.NewServer(NewRouter(newFixture(st).deps))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/runs/r1/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if line := sc.Text(); strings.HasPrefix(line, "data: ") {
			var snap live.Snapshot
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &snap); err != nil {
				t.Fatal(err)
			}
			if snap.RunID != "r1" {
				t.Errorf("run_id = %q", snap.RunID)
			}
			return
		}
	}
	t.Fatalf("no snapshot frame: %v", sc.Err())
}

func TestConfig(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.SLAAlertThreshold = 72.5
	w := get(t, f, "/api/config")
	if body := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || body != `{"sla_alert_threshold":72.5}` {
		t.Errorf("got %d %s", w.Code, body)
	}
}

func TestHealthz(t *testing.T) {
	f := newFixture(failingStore{memstore.New(), errors.New("db down")})
	w := get(t, f, "/healthz")
	if body := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || body != `{"status":"ok"}` {
		t.Errorf("got %d %s", w.Code, body)
	}
}

func TestReadyz(t *testing.T) {
	w := get(t, newFixture(memstore.New()), "/readyz")
	if body := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || body != `{"status":"ok"}` {
		t.Errorf("ok store: got %d %s", w.Code, body)
	}
	f := newFixture(failingStore{memstore.New(), errors.New("db down")})
	wantErr(t, get(t, f, "/readyz"), http.StatusServiceUnavailable, "unavailable", "", "")
	if !strings.Contains(f.logs.String(), "db down") {
		t.Errorf("ping error not logged: %s", f.logs.String())
	}
}

// deadlineStore records whether Ping got a deadline about 2 s away.
type deadlineStore struct {
	*memstore.Store
	left time.Duration
}

func (d *deadlineStore) Ping(ctx context.Context) error {
	if dl, ok := ctx.Deadline(); ok {
		d.left = time.Until(dl)
	}
	return nil
}

func TestReadyz_PingTimeout(t *testing.T) {
	ds := &deadlineStore{Store: memstore.New()}
	get(t, newFixture(ds), "/readyz")
	if ds.left <= time.Second || ds.left > 2*time.Second {
		t.Errorf("ping deadline in %v, want ~2s", ds.left)
	}
}

func TestMetrics(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.Metrics.WebhookRequests.WithLabelValues("202", "call.queued").Inc()
	w := get(t, f, "/metrics")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "webhook_requests_total") {
		t.Errorf("got %d, body lacks webhook_requests_total", w.Code)
	}
}

func TestUnknownPathIs404JSON(t *testing.T) {
	f := newFixture(memstore.New())
	for _, r := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/nope", nil),
		httptest.NewRequest(http.MethodGet, "/api/nope", nil),
		httptest.NewRequest(http.MethodPost, "/nope", nil),
		httptest.NewRequest(http.MethodDelete, "/api/runs/r1", nil),
		httptest.NewRequest(http.MethodGet, "/index.html/", nil),
		httptest.NewRequest(http.MethodGet, "/sub/", nil),
	} {
		t.Run(r.Method+" "+r.URL.Path, func(t *testing.T) {
			w := f.do(t, r)
			wantErr(t, w, http.StatusNotFound, "not_found", "", "not found")
			if a := w.Header().Get("Allow"); a != "" {
				t.Errorf("Allow = %q on a 404", a)
			}
		})
	}
}

func TestWrongMethodIs405JSON(t *testing.T) {
	f := newFixture(memstore.New())
	cases := []struct{ method, target, allow, msg string }{
		{http.MethodGet, "/webhooks/calls", "POST", "method not allowed"},
		{http.MethodPut, "/webhooks/calls", "POST", "method not allowed"},
		{http.MethodDelete, "/webhooks/calls", "POST", "method not allowed"},
		{http.MethodPost, "/", "GET, HEAD", "method not allowed"},
		{http.MethodPost, "/app.js", "GET, HEAD", "method not allowed"},
		{http.MethodPost, "/api/stats", "GET, HEAD", "method not allowed"},
		{http.MethodPut, "/api/runs/r1/snapshot", "GET, HEAD", "method not allowed"},
	}
	for _, c := range cases {
		t.Run(c.method+" "+c.target, func(t *testing.T) {
			w := f.do(t, httptest.NewRequest(c.method, c.target, nil))
			wantErr(t, w, http.StatusMethodNotAllowed, "method_not_allowed", "", c.msg)
			if a := w.Header().Get("Allow"); a != c.allow {
				t.Errorf("Allow = %q, want %q", a, c.allow)
			}
		})
	}
}

func TestWebhook_BodyLimit(t *testing.T) {
	f := newFixture(memstore.New())
	sub := &fakeSubmitter{}
	f.deps.Webhook = ingest.NewHandler(auth.NewHMAC([]string{"secret"}), sub, time.Second, f.deps.Metrics, f.deps.Log)
	body := bytes.Repeat([]byte("a"), 1<<20+1)
	w := f.do(t, httptest.NewRequest(http.MethodPost, "/webhooks/calls", bytes.NewReader(body)))
	wantErr(t, w, http.StatusRequestEntityTooLarge, "payload_too_large", "", "")
	if sub.calls != 0 {
		t.Errorf("submitted %d events", sub.calls)
	}
}

func TestWebhook_Routed(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.DashboardToken = "dash"
	var got string
	f.deps.Webhook = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = string(b)
		w.WriteHeader(http.StatusAccepted)
	})
	w := f.do(t, httptest.NewRequest(http.MethodPost, "/webhooks/calls", strings.NewReader("hi")))
	if w.Code != http.StatusAccepted || got != "hi" {
		t.Errorf("got %d body %q: webhook must not sit behind the dashboard guard", w.Code, got)
	}
}

func TestStatic(t *testing.T) {
	f := newFixture(memstore.New())
	w := get(t, f, "/")
	if w.Code != http.StatusOK || w.Body.String() != indexHTML {
		t.Fatalf("got %d %q", w.Code, w.Body.String())
	}
	if csp := w.Header().Get("Content-Security-Policy"); csp != dashboardCSP {
		t.Errorf("CSP = %q", csp)
	}
	if w := get(t, f, "/app.js"); w.Code != http.StatusOK || w.Body.String() != "console.log(1)" {
		t.Errorf("app.js: %d %q", w.Code, w.Body.String())
	}
}

func TestMiddlewareApplied(t *testing.T) {
	f := newFixture(memstore.New())
	w := get(t, f, "/healthz")
	if w.Header().Get("X-Request-ID") == "" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("headers = %v", w.Header())
	}
	if !strings.Contains(f.logs.String(), `"http_request"`) || !strings.Contains(f.logs.String(), `"/healthz"`) {
		t.Errorf("access log missing: %s", f.logs.String())
	}
	if !strings.Contains(metricsText(t, f), `route="GET /healthz"`) {
		t.Errorf("route label missing from http_request_duration_seconds")
	}
}

func metricsText(t *testing.T, f *fixture) string {
	t.Helper()
	return get(t, f, "/metrics").Body.String()
}

func TestRecoverApplied(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.Webhook = http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })
	w := f.do(t, httptest.NewRequest(http.MethodPost, "/webhooks/calls", nil))
	wantErr(t, w, http.StatusInternalServerError, "internal", "", "")
}

// Only the dashboard's own files are guarded: with a token set, an unknown
// GET path is still a 404, not a 401.
func TestUnknownPathIs404WithTokenSet(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.DashboardToken = "s3cret"
	wantErr(t, get(t, f, "/nope"), http.StatusNotFound, "not_found", "", "not found")
}

// A directory in the static FS is never listed.
func TestStaticDirectoryNotListed(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.Static = fstest.MapFS{
		"index.html":   {Data: []byte(indexHTML)},
		"assets/a.css": {Data: []byte("a{}")},
	}
	wantErr(t, get(t, f, "/assets/"), http.StatusNotFound, "not_found", "", "not found")
	wantErr(t, get(t, f, "/assets/a.css"), http.StatusNotFound, "not_found", "", "not found")
}

func TestDashboardGuard(t *testing.T) {
	f := newFixture(memstore.New())
	f.deps.DashboardToken = "s3cret"
	guarded := []string{"/", "/app.js", "/api/runs", "/api/runs/r1/snapshot", "/api/runs/r1/stream", "/api/config"}

	t.Run("no credentials", func(t *testing.T) {
		for _, p := range guarded {
			wantErr(t, get(t, f, p), http.StatusUnauthorized, "unauthorized", "", "invalid or missing credentials")
		}
	})
	t.Run("wrong credentials", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/runs?token=nope", nil)
		r.Header.Set("Authorization", "Bearer nope")
		r.AddCookie(&http.Cookie{Name: "dash_token", Value: "nope"})
		w := f.do(t, r)
		wantErr(t, w, http.StatusUnauthorized, "unauthorized", "", "")
		if w.Header().Get("Set-Cookie") != "" {
			t.Error("cookie set on failure")
		}
	})
	t.Run("query token sets cookie", func(t *testing.T) {
		w := get(t, f, "/?token=s3cret")
		if w.Code != http.StatusOK || w.Body.String() != indexHTML {
			t.Fatalf("got %d", w.Code)
		}
		c := w.Result().Cookies()
		if len(c) != 1 || c[0].Name != "dash_token" || c[0].Value != "s3cret" || !c[0].HttpOnly ||
			c[0].SameSite != http.SameSiteStrictMode || c[0].Path != "/" || c[0].Secure {
			t.Errorf("cookie = %+v", c)
		}
	})
	t.Run("secure cookie behind TLS", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/config?token=s3cret", nil)
		r.Header.Set("X-Forwarded-Proto", "https")
		if c := f.do(t, r).Result().Cookies(); len(c) != 1 || !c[0].Secure {
			t.Errorf("X-Forwarded-Proto https: cookie = %+v", c)
		}
		r = httptest.NewRequest(http.MethodGet, "/api/config?token=s3cret", nil)
		r.TLS = &tls.ConnectionState{}
		if c := f.do(t, r).Result().Cookies(); len(c) != 1 || !c[0].Secure {
			t.Errorf("TLS: cookie = %+v", c)
		}
	})
	t.Run("cookie", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/runs", nil)
		r.AddCookie(&http.Cookie{Name: "dash_token", Value: "s3cret"})
		if w := f.do(t, r); w.Code != http.StatusOK {
			t.Errorf("got %d", w.Code)
		}
	})
	t.Run("bearer", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/config", nil)
		r.Header.Set("Authorization", "Bearer s3cret")
		if w := f.do(t, r); w.Code != http.StatusOK || w.Header().Get("Set-Cookie") != "" {
			t.Errorf("got %d, Set-Cookie %q", w.Code, w.Header().Get("Set-Cookie"))
		}
	})
	t.Run("bearer scheme is case-insensitive", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/config", nil)
		r.Header.Set("Authorization", "bearer s3cret")
		if w := f.do(t, r); w.Code != http.StatusOK {
			t.Errorf("got %d", w.Code)
		}
	})
	t.Run("authorization without Bearer scheme is rejected", func(t *testing.T) {
		for _, h := range []string{"s3cret", "Basic s3cret", "Token s3cret", "Bearer", "Bearers3cret"} {
			r := httptest.NewRequest(http.MethodGet, "/api/config", nil)
			r.Header.Set("Authorization", h)
			wantErr(t, f.do(t, r), http.StatusUnauthorized, "unauthorized", "", "invalid or missing credentials")
		}
	})
	t.Run("never guarded", func(t *testing.T) {
		for _, p := range []string{"/api/stats?run_id=r1", "/healthz", "/readyz", "/metrics"} {
			if w := get(t, f, p); w.Code != http.StatusOK {
				t.Errorf("%s: got %d", p, w.Code)
			}
		}
	})
}

func TestStream_EndsOnShutdown(t *testing.T) {
	f := newFixture(memstore.New())
	shutdown := make(chan struct{})
	f.deps.StreamShutdown = shutdown
	srv := httptest.NewServer(NewRouter(f.deps))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/runs/r1/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() && !strings.HasPrefix(sc.Text(), "data: ") {
	}

	close(shutdown)
	for sc.Scan() {
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("stream did not end cleanly on shutdown: %v", err)
	}
}
