package live

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// streamRec is a goroutine-safe ResponseWriter that records frames as they are flushed.
type streamRec struct {
	mu      sync.Mutex
	header  http.Header
	status  int
	buf     bytes.Buffer
	flushed string
	flushes int
	failAt  int // 1-based index of the first Write that fails (0 = never)
	writes  int
}

func newStreamRec() *streamRec { return &streamRec{header: http.Header{}} }

func (s *streamRec) Header() http.Header { return s.header }

func (s *streamRec) WriteHeader(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status == 0 {
		s.status = code
	}
}

func (s *streamRec) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status == 0 {
		s.status = http.StatusOK
	}
	if s.failAt > 0 && s.writes+1 >= s.failAt {
		return 0, errors.New("broken pipe")
	}
	s.writes++
	return s.buf.Write(p)
}

func (s *streamRec) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushes++
	s.flushed = s.buf.String()
}

// frames returns the flushed SSE frames (without the trailing blank line).
func (s *streamRec) frames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	parts := strings.Split(s.flushed, "\n\n")
	return parts[:len(parts)-1]
}

func (s *streamRec) flushCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushes
}

// plainWriter cannot flush.
type plainWriter struct{ *httptest.ResponseRecorder }

func newPlainWriter() plainWriter { return plainWriter{httptest.NewRecorder()} }

// Write/WriteHeader/Header come from the embedded recorder, but Flush is hidden.
func (plainWriter) Flush(struct{}) {}

// wrapper mimics the httpx middleware writers: it always has Flush, and Unwraps.
type wrapper struct{ http.ResponseWriter }

func (w wrapper) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
func (w wrapper) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func streamReq(ctx context.Context, run string) *http.Request {
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/runs/"+run+"/stream", nil)
	r.SetPathValue("run_id", run)
	return r
}

type sseHarness struct {
	*hubHarness
	handler http.Handler
}

func newSSEHarness(t *testing.T, ping time.Duration) *sseHarness {
	t.Helper()
	h := newHubHarness(t, 10*time.Millisecond)
	return &sseHarness{hubHarness: h, handler: NewSSEHandler(h.hub, h.load.load, ping, slog.New(slog.NewJSONHandler(h.logs, nil)))}
}

// serve runs the handler in the background and returns a func that cancels
// the request and waits for the handler to return.
func (h *sseHarness) serve(t *testing.T, w http.ResponseWriter, run string) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { h.handler.ServeHTTP(w, streamReq(ctx, run)); close(done) }()
	synctest.Wait()
	return func() { cancel(); <-done }
}

func decodeSnapshot(t *testing.T, frame string) Snapshot {
	t.Helper()
	const prefix = "event: snapshot\ndata: "
	if !strings.HasPrefix(frame, prefix) || strings.Count(frame, "\n") != 1 {
		t.Fatalf("frame %q is not a single-line snapshot event", frame)
	}
	var s Snapshot
	if err := json.Unmarshal([]byte(strings.TrimPrefix(frame, prefix)), &s); err != nil {
		t.Fatalf("decode %q: %v", frame, err)
	}
	return s
}

func TestSSE_SendsSnapshotOnConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newSSEHarness(t, time.Hour)
		h.run(t)
		h.load.set("r", 42)
		rec := newStreamRec()
		stop := h.serve(t, rec, "r")
		defer stop()

		fr := rec.frames()
		if len(fr) != 2 || fr[0] != "retry: 2000" {
			t.Fatalf("frames = %q, want retry then snapshot", fr)
		}
		if s := decodeSnapshot(t, fr[1]); s.RunID != "r" || s.Stats.TotalCalls != 42 {
			t.Fatalf("snapshot = %+v", s)
		}

		// A later change is pushed as another full snapshot.
		h.load.set("r", 43)
		h.hub.Notify("r")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		fr = rec.frames()
		if len(fr) != 3 {
			t.Fatalf("frames = %q, want a pushed snapshot", fr)
		}
		if s := decodeSnapshot(t, fr[2]); s.Stats.TotalCalls != 43 {
			t.Fatalf("pushed snapshot = %+v", s)
		}
	})
}

func TestSSE_HeadersAndFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newSSEHarness(t, time.Hour)
		h.run(t)
		rec := newStreamRec()
		stop := h.serve(t, wrapper{rec}, "r") // through an Unwrap-ing middleware writer
		defer stop()

		if rec.status != http.StatusOK {
			t.Fatalf("status = %d", rec.status)
		}
		for k, v := range map[string]string{
			"Content-Type": "text/event-stream", "Cache-Control": "no-cache", "X-Accel-Buffering": "no",
		} {
			if got := rec.header.Get(k); got != v {
				t.Fatalf("%s = %q, want %q", k, got, v)
			}
		}
		if n, f := rec.flushCount(), len(rec.frames()); n < f || f != 2 {
			t.Fatalf("flushes = %d for %d frames, want >= 1 per frame", n, f)
		}
		for range 3 {
			h.hub.Notify("r")
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()
		}
		if n, f := rec.flushCount(), len(rec.frames()); n < f || f != 5 {
			t.Fatalf("flushes = %d for %d frames, want >= 1 per frame", n, f)
		}
		if g := testutil.ToFloat64(h.m.SSEClients); g != 1 {
			t.Fatalf("SSEClients = %v, want 1 while connected", g)
		}
	})
}

func TestSSE_PingAndClientDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newSSEHarness(t, 20*time.Millisecond)
		h.run(t)
		rec := newStreamRec()
		stop := h.serve(t, rec, "r")
		time.Sleep(25 * time.Millisecond)
		synctest.Wait()
		fr := rec.frames()
		if len(fr) != 3 || fr[2] != ": ping" {
			t.Fatalf("frames = %q, want a ping after the snapshot", fr)
		}
		stop() // returns only once the handler has returned
		if g := testutil.ToFloat64(h.m.SSEClients); g != 0 {
			t.Fatalf("SSEClients = %v, want 0 after disconnect", g)
		}
	})
}

func TestSSE_WriteErrorEndsStream(t *testing.T) {
	for name, tc := range map[string]struct {
		failAt  int
		trigger func(h *sseHarness)
	}{
		"retry":            {failAt: 1},
		"initial snapshot": {failAt: 2},
		"pushed snapshot":  {failAt: 3, trigger: func(h *sseHarness) { h.hub.Notify("r") }},
		"ping":             {failAt: 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newSSEHarness(t, 20*time.Millisecond)
				h.run(t)
				rec := newStreamRec()
				rec.failAt = tc.failAt
				done := make(chan struct{})
				go func() { h.handler.ServeHTTP(rec, streamReq(t.Context(), "r")); close(done) }()
				synctest.Wait()
				if tc.trigger != nil {
					tc.trigger(h)
				}
				time.Sleep(30 * time.Millisecond)
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Fatal("handler still running after a write error")
				}
				if g := testutil.ToFloat64(h.m.SSEClients); g != 0 {
					t.Fatalf("SSEClients = %v, want 0", g)
				}
			})
		})
	}
}

func assertError(t *testing.T, rec *httptest.ResponseRecorder, status int, want string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d", rec.Code, status)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func TestSSE_LoaderErrorOnConnect(t *testing.T) {
	h := newSSEHarness(t, time.Hour)
	h.load.err = errors.New("db down")
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, streamReq(t.Context(), "r"))
	assertError(t, rec, http.StatusServiceUnavailable, `{"error":{"code":"unavailable","message":"snapshot unavailable"}}`)
	if g := testutil.ToFloat64(h.m.SSEClients); g != 0 {
		t.Fatalf("SSEClients = %v, want 0", g)
	}
	if !strings.Contains(h.logs.String(), "db down") {
		t.Fatalf("logs = %s", h.logs.String())
	}
}

func TestSSE_NoFlusher(t *testing.T) {
	for name, w := range map[string]func() (http.ResponseWriter, *httptest.ResponseRecorder){
		"plain": func() (http.ResponseWriter, *httptest.ResponseRecorder) {
			p := newPlainWriter()
			return p, p.ResponseRecorder
		},
		// A middleware wrapper has Flush, but the writer it wraps cannot flush.
		"wrapped": func() (http.ResponseWriter, *httptest.ResponseRecorder) {
			p := newPlainWriter()
			return wrapper{p}, p.ResponseRecorder
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSSEHarness(t, time.Hour)
			rw, rec := w()
			h.handler.ServeHTTP(rw, streamReq(t.Context(), "r"))
			assertError(t, rec, http.StatusInternalServerError, `{"error":{"code":"internal","message":"streaming unsupported"}}`)
			if n := h.load.count("r"); n != 0 {
				t.Fatalf("loader called %d times", n)
			}
			if g := testutil.ToFloat64(h.m.SSEClients); g != 0 {
				t.Fatalf("SSEClients = %v, want 0", g)
			}
		})
	}
}

func TestSSE_MissingRunID(t *testing.T) {
	h := newSSEHarness(t, time.Hour)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, streamReq(t.Context(), ""))
	assertError(t, rec, http.StatusBadRequest, `{"error":{"code":"missing_field","message":"run_id is required","field":"run_id"}}`)
}

func TestSSE_ShutdownEndsStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.run(t)
		shutdown := make(chan struct{})
		handler := NewSSEHandler(h.hub, h.load.load, time.Hour, slog.New(slog.NewJSONHandler(h.logs, nil)), WithShutdown(shutdown))
		rec := newStreamRec()
		returned := make(chan struct{})
		// The request context is never cancelled: only shutdown can end the stream.
		go func() { handler.ServeHTTP(rec, streamReq(t.Context(), "r")); close(returned) }()
		synctest.Wait()
		if fr := rec.frames(); len(fr) != 2 {
			t.Fatalf("frames = %q, want retry then snapshot before shutdown", fr)
		}

		close(shutdown)
		synctest.Wait()
		select {
		case <-returned:
		default:
			t.Fatal("handler still streaming after shutdown")
		}
	})
}
