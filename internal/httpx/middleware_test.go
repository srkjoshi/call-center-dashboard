package httpx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"callcenter/internal/obs"
)

func newTestLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return obs.NewLogger(&buf, slog.LevelDebug), &buf
}

func TestChainOrder(t *testing.T) {
	var calls []string
	mk := func(name string) Middleware {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls = append(calls, name+">")
				next.ServeHTTP(w, r)
				calls = append(calls, "<"+name)
			})
		}
	}
	h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		calls = append(calls, "h")
	}), mk("a"), mk("b"))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	if got := strings.Join(calls, " "); got != "a> b> h <b <a" {
		t.Fatalf("order = %q", got)
	}
}

func TestRequestIDGeneratedWhenAbsent(t *testing.T) {
	var ctxID string
	h := RequestID()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctxID = RequestIDFrom(r.Context())
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	got := rec.Header().Get("X-Request-ID")
	if len(got) != 32 || !validRequestID(got) {
		t.Fatalf("generated id = %q", got)
	}
	if ctxID != got {
		t.Fatalf("ctx id %q != header id %q", ctxID, got)
	}
}

func TestRequestIDEchoesValidInbound(t *testing.T) {
	var ctxID string
	h := RequestID()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctxID = RequestIDFrom(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Request-ID", "abc-123_X.y")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if got := rec.Header().Get("X-Request-ID"); got != "abc-123_X.y" || ctxID != got {
		t.Fatalf("header %q ctx %q", got, ctxID)
	}
}

func TestRequestIDReplacesInvalidInbound(t *testing.T) {
	for _, bad := range []string{"has space", "evil\nline", strings.Repeat("a", 65), "a/b"} {
		h := RequestID()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("X-Request-ID", bad)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		got := rec.Header().Get("X-Request-ID")
		if got == bad || len(got) != 32 {
			t.Fatalf("inbound %q: got %q, want fresh id", bad, got)
		}
	}
	if !validRequestID(strings.Repeat("a", 64)) {
		t.Fatal("64 chars must be accepted")
	}
}

func TestRequestIDFromEmptyContext(t *testing.T) {
	if got := RequestIDFrom(httptest.NewRequest(http.MethodGet, "/", nil).Context()); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestRecoverPanicReturns500AndLogs(t *testing.T) {
	l, buf := newTestLogger()
	m := obs.NewMetrics()
	h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}), RequestID(), Recover(l, m))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	var body struct {
		Error struct{ Code string } `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Error.Code != "internal" {
		t.Fatalf("body = %q", rec.Body.String())
	}
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("log = %q", buf.String())
	}
	if line["msg"] != "panic" || line["panic"] != "boom" || line["level"] != "ERROR" {
		t.Fatalf("log line = %v", line)
	}
	if s, _ := line["stack"].(string); !strings.Contains(s, "goroutine") {
		t.Fatalf("stack missing: %v", line["stack"])
	}
	if line["request_id"] != rec.Header().Get("X-Request-ID") {
		t.Fatalf("request_id = %v", line["request_id"])
	}
	if line["method"] != "GET" || line["path"] != "/" {
		t.Fatalf("method/path = %v %v", line["method"], line["path"])
	}
	if n := testutil.ToFloat64(m.Panics); n != 1 {
		t.Fatalf("http_panics_total = %v", n)
	}
}

func TestRecoverAfterResponseStartedAborts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start func(http.ResponseWriter)
		body  string
	}{
		{"after write", func(w http.ResponseWriter) { _, _ = io.WriteString(w, "partial") }, "partial"},
		{"after header", func(w http.ResponseWriter) { w.WriteHeader(http.StatusAccepted) }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, buf := newTestLogger()
			m := obs.NewMetrics()
			h := Recover(l, m)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				tc.start(w)
				panic("late boom")
			}))
			rec := httptest.NewRecorder()
			func() {
				defer func() {
					if r := recover(); r != http.ErrAbortHandler {
						t.Fatalf("recovered %v, want ErrAbortHandler", r)
					}
				}()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			}()
			if rec.Body.String() != tc.body {
				t.Fatalf("body = %q, want %q (no JSON error appended)", rec.Body.String(), tc.body)
			}
			if !strings.Contains(buf.String(), `"panic":"late boom"`) {
				t.Fatalf("log = %q", buf.String())
			}
			if n := testutil.ToFloat64(m.Panics); n != 1 {
				t.Fatalf("http_panics_total = %v", n)
			}
		})
	}
}

func TestRecoverAfterInformationalHeaderStillWrites500(t *testing.T) {
	// A 1xx is not the final response, so the 500 can still be sent. A real
	// server is used because httptest.ResponseRecorder treats 1xx as final.
	l, _ := newTestLogger()
	srv := httptest.NewServer(Recover(l, obs.NewMetrics())(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		panic("boom")
	})))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(string(body), `"internal"`) {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
}

type panicValue struct {
	Code int
	Why  string
}

func TestRecoverLogsPanicValueWithSprint(t *testing.T) {
	l, buf := newTestLogger()
	v := panicValue{Code: 7, Why: "disk full"}
	h := Recover(l, obs.NewMetrics())(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(v)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("log = %q", buf.String())
	}
	if want := fmt.Sprint(v); line["panic"] != want {
		t.Fatalf("panic = %#v, want %q", line["panic"], want)
	}
}

func TestRecoverWriterFlushes(t *testing.T) {
	l, _ := newTestLogger()
	var isFlusher bool
	h := Recover(l, obs.NewMetrics())(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var f http.Flusher
		f, isFlusher = w.(http.Flusher)
		if isFlusher {
			_, _ = io.WriteString(w, "data: x\n\n")
			f.Flush()
		}
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if !isFlusher || !rec.Flushed || rec.Body.String() != "data: x\n\n" {
		t.Fatalf("flusher=%v flushed=%v body=%q", isFlusher, rec.Flushed, rec.Body.String())
	}
}

func TestStartedWriterFlushWithoutUnderlyingFlusher(t *testing.T) {
	sw := &startedWriter{ResponseWriter: noFlushWriter{httptest.NewRecorder()}}
	sw.Flush() // must not panic
	if sw.Unwrap() == nil {
		t.Fatal("Unwrap returned nil")
	}
}

func TestRecoverPassesNormalRequests(t *testing.T) {
	l, buf := newTestLogger()
	h := Recover(l, obs.NewMetrics())(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusNoContent || buf.Len() != 0 {
		t.Fatalf("status %d log %q", rec.Code, buf.String())
	}
}

func TestRecoverRepanicsErrAbortHandler(t *testing.T) {
	l, buf := newTestLogger()
	m := obs.NewMetrics()
	h := Recover(l, m)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		if r := recover(); r != http.ErrAbortHandler {
			t.Fatalf("recovered %v, want ErrAbortHandler", r)
		}
		if buf.Len() != 0 {
			t.Fatalf("abort must not be logged: %q", buf.String())
		}
		if n := testutil.ToFloat64(m.Panics); n != 0 {
			t.Fatalf("abort must not be counted: %v", n)
		}
	}()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
}

func TestAccessLogLogsAndObserves(t *testing.T) {
	l, buf := newTestLogger()
	m := obs.NewMetrics()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /tea", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		w.WriteHeader(http.StatusOK) // superfluous; must not change the captured status
	})
	h := Chain(mux, RequestID(), AccessLog(l, m))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/tea", nil))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("want one log line, got %q", buf.String())
	}
	var line map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &line); err != nil {
		t.Fatal(err)
	}
	if line["method"] != "GET" || line["path"] != "/tea" || line["status"] != float64(418) {
		t.Fatalf("log line = %v", line)
	}
	if _, ok := line["latency_ms"].(float64); !ok {
		t.Fatalf("latency_ms missing: %v", line)
	}
	if line["request_id"] != rec.Header().Get("X-Request-ID") {
		t.Fatalf("request_id = %v", line["request_id"])
	}
	if n := testutil.CollectAndCount(m.HTTPDuration, "http_request_duration_seconds"); n != 1 {
		t.Fatalf("series = %d", n)
	}
	assertHTTPSeries(t, m, "GET /tea", "418")
}

func TestAccessLogIgnoresInformationalStatus(t *testing.T) {
	l, buf := newTestLogger()
	m := obs.NewMetrics()
	h := AccessLog(l, m)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusOK)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["status"] != float64(200) {
		t.Fatalf("status = %v", line["status"])
	}
	assertHTTPSeries(t, m, "unmatched", "200")
}

func TestAccessLogUnmatchedRouteAndImplicit200(t *testing.T) {
	l, buf := newTestLogger()
	m := obs.NewMetrics()
	h := AccessLog(l, m)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/some/raw/path", nil))

	if rec.Body.String() != "ok" {
		t.Fatalf("body = %q", rec.Body.String())
	}
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["status"] != float64(200) {
		t.Fatalf("status = %v", line["status"])
	}
	assertHTTPSeries(t, m, "unmatched", "200")
}

func assertHTTPSeries(t *testing.T, m *obs.Metrics, route, status string) {
	t.Helper()
	fams, err := m.Reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() != "http_request_duration_seconds" {
			continue
		}
		for _, metric := range f.GetMetric() {
			labels := map[string]string{}
			for _, lp := range metric.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["route"] == route && labels["status"] == status && metric.GetHistogram().GetSampleCount() == 1 {
				return
			}
		}
	}
	t.Fatalf("no http_request_duration_seconds{route=%q,status=%q} with one sample", route, status)
}

func TestAccessLogWriterFlushes(t *testing.T) {
	l, _ := newTestLogger()
	var isFlusher bool
	h := AccessLog(l, obs.NewMetrics())(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var f http.Flusher
		f, isFlusher = w.(http.Flusher)
		if isFlusher {
			_, _ = io.WriteString(w, "data: x\n\n")
			f.Flush()
		}
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if !isFlusher || !rec.Flushed {
		t.Fatalf("flusher=%v flushed=%v", isFlusher, rec.Flushed)
	}
}

func TestStatusWriterFlushWithoutUnderlyingFlusher(t *testing.T) {
	sw := &statusWriter{ResponseWriter: noFlushWriter{httptest.NewRecorder()}}
	sw.Flush() // must not panic
	if sw.Unwrap() == nil {
		t.Fatal("Unwrap returned nil")
	}
}

type noFlushWriter struct{ http.ResponseWriter }

func TestBodyLimit(t *testing.T) {
	var readErr error
	h := BodyLimit(10)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, readErr = io.ReadAll(r.Body)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("x", 11))))
	if !IsTooLarge(readErr) {
		t.Fatalf("IsTooLarge(%v) = false", readErr)
	}

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader("short")))
	if readErr != nil {
		t.Fatalf("small body err = %v", readErr)
	}
	if IsTooLarge(errors.New("other")) || IsTooLarge(nil) {
		t.Fatal("IsTooLarge true for unrelated error")
	}
}

func TestSecurityHeaders(t *testing.T) {
	h := SecurityHeaders()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q", got)
	}
	if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
		t.Fatalf("Referrer-Policy = %q", got)
	}
}

func TestAccessLogHandlerWritesNothingIs200(t *testing.T) {
	l, buf := newTestLogger()
	m := obs.NewMetrics()
	AccessLog(l, m)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if !strings.Contains(buf.String(), `"status":200`) {
		t.Fatalf("log = %q", buf.String())
	}
	assertHTTPSeries(t, m, "unmatched", "200")
}
