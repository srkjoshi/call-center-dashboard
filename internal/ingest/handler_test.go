package ingest

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"callcenter/internal/auth"
	"callcenter/internal/event"
	"callcenter/internal/httpx"
	"callcenter/internal/obs"
)

const testSecret = "s3cret"

// fakeSubmitter returns res/err, or blocks until ctx is done when block is set.
type fakeSubmitter struct {
	mu    sync.Mutex
	res   Result
	err   error
	block bool
	calls []event.Event
}

func (f *fakeSubmitter) Submit(ctx context.Context, ev event.Event) (Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, ev)
	f.mu.Unlock()
	if f.block {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return f.res, f.err
}

func (f *fakeSubmitter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func sign(body []byte) string {
	m := hmac.New(sha256.New, []byte(testSecret))
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

const validBody = `{"event_id":"e1","run_id":"r1","type":"call.answered","occurred_at":"2026-01-15T23:52:07.000Z","call_id":"c1","agent_id":"a1","data":{}}`

type webhookHarness struct {
	h   http.Handler
	sub *fakeSubmitter
	m   *obs.Metrics
	log *bytes.Buffer
}

func newWebhookHarness(sub *fakeSubmitter, ackTimeout time.Duration, opts ...Option) *webhookHarness {
	var buf bytes.Buffer
	m := obs.NewMetrics()
	l := obs.NewLogger(&buf, slog.LevelDebug)
	h := NewHandler(auth.NewHMAC([]string{testSecret}), sub, ackTimeout, m, l, opts...)
	h = httpx.Chain(h, httpx.RequestID(), httpx.BodyLimit(1<<20))
	return &webhookHarness{h: h, sub: sub, m: m, log: &buf}
}

func (hs *webhookHarness) do(method, body, sig string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/webhooks", strings.NewReader(body))
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	rec := httptest.NewRecorder()
	hs.h.ServeHTTP(rec, req)
	return rec
}

type respBody struct {
	Status  string `json:"status"`
	EventID string `json:"event_id"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Field   string `json:"field"`
	} `json:"error"`
}

func decodeResp(t *testing.T, rec *httptest.ResponseRecorder) respBody {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var b respBody
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return b
}

func TestHandler_Contract(t *testing.T) {
	big := `{"event_id":"` + strings.Repeat("x", 1<<20) + `"}`
	unknownType := `{"event_id":"e9","run_id":"r1","type":"call.transferred","occurred_at":"2026-01-15T23:52:07Z"}`
	missing := `{"run_id":"r1","type":"call.answered","occurred_at":"2026-01-15T23:52:07Z"}`
	badTS := `{"event_id":"e1","run_id":"r1","type":"call.answered","occurred_at":"yesterday","call_id":"c1","agent_id":"a1"}`

	tests := []struct {
		name       string
		method     string
		body       string
		sig        string // "" = sign body correctly; "-" = no signature header
		res        Result
		err        error
		wantStatus int
		wantField  string // status (success) or error.code
		wantErrFld string
		wantID     string
		wantSubmit int
		wantHeader [2]string
	}{
		{name: "accepted", method: "POST", body: validBody, res: Accepted, wantStatus: 202, wantField: "accepted", wantID: "e1", wantSubmit: 1},
		{name: "duplicate", method: "POST", body: validBody, res: Duplicate, wantStatus: 200, wantField: "duplicate", wantID: "e1", wantSubmit: 1},
		{name: "unknown type ignored", method: "POST", body: unknownType, wantStatus: 200, wantField: "ignored", wantID: "e9"},
		{name: "bad signature valid body", method: "POST", body: validBody, sig: "sha256=00", wantStatus: 401, wantField: "unauthorized"},
		{name: "missing signature", method: "POST", body: validBody, sig: "-", wantStatus: 401, wantField: "unauthorized"},
		{name: "bad signature invalid json", method: "POST", body: `{nope`, sig: "sha256=00", wantStatus: 401, wantField: "unauthorized"},
		{name: "invalid json", method: "POST", body: `{nope`, wantStatus: 400, wantField: event.CodeInvalidJSON},
		{name: "not an object", method: "POST", body: `[1,2]`, wantStatus: 400, wantField: event.CodeInvalidJSON},
		{name: "missing field", method: "POST", body: missing, wantStatus: 400, wantField: event.CodeMissingField, wantErrFld: "event_id"},
		{name: "invalid field", method: "POST", body: badTS, wantStatus: 400, wantField: event.CodeInvalidField, wantErrFld: "occurred_at"},
		{name: "wrong method", method: "GET", body: "", wantStatus: 405, wantField: "method_not_allowed", wantHeader: [2]string{"Allow", "POST"}},
		{name: "too large", method: "POST", body: big, wantStatus: 413, wantField: "payload_too_large"},
		{name: "overloaded", method: "POST", body: validBody, err: ErrOverloaded, wantStatus: 503, wantField: "unavailable", wantSubmit: 1, wantHeader: [2]string{"Retry-After", "1"}},
		{name: "store unavailable", method: "POST", body: validBody, err: errors.Join(ErrUnavailable, errors.New("db down")), wantStatus: 503, wantField: "unavailable", wantSubmit: 1, wantHeader: [2]string{"Retry-After", "1"}},
		{name: "unexpected error", method: "POST", body: validBody, err: errors.New("boom"), wantStatus: 500, wantField: "internal", wantSubmit: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hs := newWebhookHarness(&fakeSubmitter{res: tc.res, err: tc.err}, time.Second)
			sig := tc.sig
			switch sig {
			case "":
				sig = sign([]byte(tc.body))
			case "-":
				sig = ""
			}
			rec := hs.do(tc.method, tc.body, sig)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tc.wantStatus, rec.Body)
			}
			b := decodeResp(t, rec)
			if tc.wantStatus < 300 {
				if b.Status != tc.wantField || b.EventID != tc.wantID || b.Error != nil {
					t.Fatalf("body = %s", rec.Body)
				}
			} else {
				if b.Error == nil || b.Error.Code != tc.wantField || b.Error.Field != tc.wantErrFld || b.Error.Message == "" {
					t.Fatalf("body = %s", rec.Body)
				}
			}
			if got := hs.sub.count(); got != tc.wantSubmit {
				t.Fatalf("Submit called %d times, want %d", got, tc.wantSubmit)
			}
			if k := tc.wantHeader[0]; k != "" && rec.Header().Get(k) != tc.wantHeader[1] {
				t.Fatalf("%s = %q, want %q", k, rec.Header().Get(k), tc.wantHeader[1])
			}
			if rec.Header().Get("WWW-Authenticate") != "" {
				t.Fatal("WWW-Authenticate set without the option")
			}
		})
	}
}

func TestHandler_Messages(t *testing.T) {
	tests := []struct {
		name, method, body, sig string
		err                     error
		want                    string
	}{
		{"401", "POST", validBody, "sha256=00", nil, "invalid or missing credentials"},
		{"405", "PUT", "", "", nil, "method not allowed"},
		{"413", "POST", strings.Repeat("x", 1<<20+1), "", nil, "request body exceeds 1 MiB"},
		{"503", "POST", validBody, "", ErrOverloaded, "temporarily unavailable, retry"},
		{"500", "POST", validBody, "", errors.New("secret internals"), "internal error"},
		{"400", "POST", `{"event_id":"e1","run_id":"r1","type":"call.answered","occurred_at":"x"}`, "", nil, "occurred_at: not an RFC 3339 timestamp"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hs := newWebhookHarness(&fakeSubmitter{err: tc.err}, time.Second)
			sig := tc.sig
			if sig == "" {
				sig = sign([]byte(tc.body))
			}
			b := decodeResp(t, hs.do(tc.method, tc.body, sig))
			if b.Error == nil || b.Error.Message != tc.want {
				t.Fatalf("message = %+v, want %q", b.Error, tc.want)
			}
		})
	}
}

// Submit reports Accepted (the zero Result) alongside an error; the error wins.
func TestHandler_ErrorWinsOverZeroResult(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{res: Accepted, err: ErrUnavailable}, time.Second)
	if rec := hs.do("POST", validBody, sign([]byte(validBody))); rec.Code != 503 {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestHandler_SubmitGetsDecodedEvent(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{res: Accepted}, time.Second)
	hs.do("POST", validBody, sign([]byte(validBody)))
	ev := hs.sub.calls[0]
	if ev.EventID != "e1" || ev.Type != event.CallAnswered || string(ev.Raw) != validBody {
		t.Fatalf("submitted %+v", ev)
	}
}

func TestHandler_AckTimeoutReturns503(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{block: true}, 50*time.Millisecond)
	start := time.Now()
	rec := hs.do("POST", validBody, sign([]byte(validBody)))
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("took %v", d)
	}
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("status = %d, Retry-After = %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	if b := decodeResp(t, rec); b.Error == nil || b.Error.Code != "unavailable" {
		t.Fatalf("body = %s", rec.Body)
	}
	if got := testutil.ToFloat64(hs.m.WebhookRequests.WithLabelValues("503", "call.answered")); got != 1 {
		t.Fatalf("webhook_requests_total{503} = %v", got)
	}
}

func TestHandler_ClientCanceled(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{block: true}, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(ctx, "POST", "/webhooks", strings.NewReader(validBody))
	req.Header.Set("X-Signature", sign([]byte(validBody)))
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { hs.h.ServeHTTP(rec, req); close(done) }()
	for hs.sub.count() == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if rec.Code != 503 {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(hs.log.String(), `"level":"DEBUG"`) || strings.Contains(hs.log.String(), `"level":"WARN"`) {
		t.Fatalf("log = %s", hs.log)
	}
}

func TestHandler_WWWAuthenticate(t *testing.T) {
	with := newWebhookHarness(&fakeSubmitter{}, time.Second, WithWWWAuthenticate("Bearer"))
	rec := with.do("POST", validBody, "")
	if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("status = %d, WWW-Authenticate = %q", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	ok := with.do("POST", validBody, sign([]byte(validBody)))
	if ok.Header().Get("WWW-Authenticate") != "" {
		t.Fatal("WWW-Authenticate set on a non-401")
	}
	without := newWebhookHarness(&fakeSubmitter{}, time.Second)
	if got := without.do("POST", validBody, "").Header().Get("WWW-Authenticate"); got != "" {
		t.Fatalf("WWW-Authenticate = %q without the option", got)
	}
}

func TestHandler_Metrics(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{res: Accepted}, time.Second)
	hs.do("POST", validBody, sign([]byte(validBody)))
	hs.do("POST", validBody, sign([]byte(validBody)))
	unknown := `{"event_id":"e9","run_id":"r1","type":"call.transferred","occurred_at":"2026-01-15T23:52:07Z"}`
	hs.do("POST", unknown, sign([]byte(unknown)))
	hs.do("POST", `{nope`, sign([]byte(`{nope`)))
	hs.do("GET", "", "")

	for _, c := range []struct {
		status, typ string
		want        float64
	}{
		{"202", "call.answered", 2},
		{"200", "other", 1},
		{"200", "call.transferred", 0}, // never the raw sender value
		{"400", "unknown", 1},
		{"405", "unknown", 1},
	} {
		if got := testutil.ToFloat64(hs.m.WebhookRequests.WithLabelValues(c.status, c.typ)); got != c.want {
			t.Errorf("webhook_requests_total{status=%q,type=%q} = %v, want %v", c.status, c.typ, got, c.want)
		}
	}
	// AckLatency is observed only for requests that reached Submit.
	if c := histCount(t, hs.m); c != 2 {
		t.Fatalf("ack latency count = %d, want 2", c)
	}
}

func histCount(t *testing.T, m *obs.Metrics) uint64 {
	t.Helper()
	mfs, err := m.Reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "webhook_ack_latency_seconds" {
			return mf.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	t.Fatal("histogram not found")
	return 0
}

type logLine struct {
	Level     string `json:"level"`
	RequestID string `json:"request_id"`
	Status    int    `json:"status"`
	Code      string `json:"code"`
	Body      string `json:"body"`
}

func logLines(t *testing.T, buf *bytes.Buffer) []logLine {
	t.Helper()
	var out []logLine
	for _, s := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if s == "" {
			continue
		}
		var l logLine
		if err := json.Unmarshal([]byte(s), &l); err != nil {
			t.Fatalf("log line %q: %v", s, err)
		}
		out = append(out, l)
	}
	return out
}

func TestHandler_Logs400WithTruncatedBody(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{}, time.Second)
	body := `{"event_id":` + strings.Repeat("9", 600)
	req := httptest.NewRequest("POST", "/webhooks", strings.NewReader(body))
	req.Header.Set("X-Signature", sign([]byte(body)))
	req.Header.Set("X-Request-ID", "req-42")
	hs.h.ServeHTTP(httptest.NewRecorder(), req)

	lines := logLines(t, hs.log)
	if len(lines) != 1 {
		t.Fatalf("got %d log lines: %s", len(lines), hs.log)
	}
	l := lines[0]
	if l.RequestID != "req-42" || l.Status != 400 || l.Code != event.CodeInvalidJSON {
		t.Fatalf("log = %+v", l)
	}
	if l.Body != body[:256] {
		t.Fatalf("body logged %d bytes: %q", len(l.Body), l.Body)
	}
	if strings.Contains(hs.log.String(), "X-Signature") || strings.Contains(hs.log.String(), sign([]byte(body))) {
		t.Fatal("log contains signature header")
	}
}

func TestHandler_LogsOnlyNon2xx(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{res: Duplicate}, time.Second)
	hs.do("POST", validBody, sign([]byte(validBody)))
	if hs.log.Len() != 0 {
		t.Fatalf("2xx logged: %s", hs.log)
	}
	hs.do("POST", validBody, "sha256=00")
	lines := logLines(t, hs.log)
	if len(lines) != 1 || lines[0].Status != 401 || lines[0].Code != "unauthorized" || lines[0].Body != "" {
		t.Fatalf("log = %+v", lines)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestHandler_BodyReadError(t *testing.T) {
	hs := newWebhookHarness(&fakeSubmitter{}, time.Second)
	req := httptest.NewRequest("POST", "/webhooks", errReader{})
	rec := httptest.NewRecorder()
	hs.h.ServeHTTP(rec, req)
	if rec.Code != 400 {
		t.Fatalf("status = %d", rec.Code)
	}
	if b := decodeResp(t, rec); b.Error == nil || b.Error.Code != event.CodeInvalidJSON {
		t.Fatalf("body = %s", rec.Body)
	}
	if hs.sub.count() != 0 {
		t.Fatal("Submit called")
	}
}

// Decode only returns *ValidationError or ErrUnknownType; any other error is a bug → 500.
func TestHandler_UnexpectedDecodeError(t *testing.T) {
	h := NewHandler(auth.None(), &fakeSubmitter{}, time.Second, obs.NewMetrics(), obs.NewLogger(io.Discard, slog.LevelDebug)).(*handler)
	h.decode = func([]byte) (event.Event, error) { return event.Event{}, errors.New("weird") }
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/webhooks", strings.NewReader(validBody)))
	if rec.Code != 500 {
		t.Fatalf("status = %d", rec.Code)
	}
	if b := decodeResp(t, rec); b.Error == nil || b.Error.Code != "internal" || b.Error.Message != "internal error" {
		t.Fatalf("body = %s", rec.Body)
	}
}
