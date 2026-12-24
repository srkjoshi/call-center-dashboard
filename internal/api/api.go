// Package api assembles the HTTP router: the webhook, the read API, the SSE
// stream, health, metrics and the static dashboard, behind the middleware chain.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"callcenter/internal/httpx"
	"callcenter/internal/live"
	"callcenter/internal/obs"
	"callcenter/internal/stats"
	"callcenter/internal/store"
)

const (
	maxWebhookBody = 1 << 20
	runsLimit      = 50
	pingInterval   = 15 * time.Second
	readyTimeout   = 2 * time.Second
	// /api/stats waits up to statsWait, polling every statsPoll, for events
	// already accepted but not yet projected, so a reader right after a 2xx
	// sees them; past the wait it answers with the state as it is.
	statsWait    = time.Second
	statsPoll    = 25 * time.Millisecond
	cookieName   = "dash_token"
	dashboardCSP = "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; frame-ancestors 'none'"
)

// Deps is everything the router serves from.
type Deps struct {
	Store             store.Store
	Webhook           http.Handler
	Hub               *live.Hub
	Metrics           *obs.Metrics
	Log               *slog.Logger
	DashboardToken    string // empty: the dashboard is open
	SLAAlertThreshold float64
	Static            fs.FS
	// StreamShutdown, once closed, ends every open SSE stream; nil never fires.
	StreamShutdown <-chan struct{}
}

// NewRouter returns the service's HTTP handler. Unknown paths answer 404 and
// wrong methods 405 (with Allow), both as JSON errors.
func NewRouter(d Deps) http.Handler {
	a := &api{d: d}
	guard := newGuard(d.DashboardToken)
	load := live.StoreLoader(d.Store.RunState, time.Now)
	webhook := httpx.Chain(d.Webhook, httpx.BodyLimit(maxWebhookBody))

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/calls", webhook)
	mux.HandleFunc("GET /api/stats", a.stats)
	mux.Handle("GET /api/runs", guard(http.HandlerFunc(a.runs)))
	mux.Handle("GET /api/runs/{run_id}/snapshot", guard(a.snapshot(load)))
	// Streams are long-lived, so they land in the +Inf http_request_duration_seconds bucket.
	mux.Handle("GET /api/runs/{run_id}/stream", guard(live.NewSSEHandler(d.Hub, load, pingInterval, d.Log, live.WithShutdown(d.StreamShutdown))))
	mux.Handle("GET /api/config", guard(http.HandlerFunc(a.config)))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeOK(w) })
	mux.HandleFunc("GET /readyz", a.readyz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(d.Metrics.Reg, promhttp.HandlerOpts{}))
	// The dashboard is served on exact paths only (no catch-all), so any other
	// path is the mux's own 404, and a wrong method its own 405 with an
	// accurate Allow header.
	static := guard(a.static())
	mux.Handle("GET /{$}", static)
	for _, name := range staticFiles(d.Static) {
		mux.Handle("GET /"+name, static)
	}

	return httpx.Chain(a.jsonFallback(mux),
		httpx.RequestID(), httpx.AccessLog(d.Log, d.Metrics), httpx.Recover(d.Log, d.Metrics), httpx.SecurityHeaders())
}

type api struct{ d Deps }

func (a *api) stats(w http.ResponseWriter, r *http.Request) {
	runID := r.URL.Query().Get("run_id")
	if runID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "missing_field", "run_id", "run_id is required")
		return
	}
	if err := a.awaitProjection(r.Context(), runID); err != nil {
		a.unavailable(w, r, "stats", err, "run_id", runID)
		return
	}
	rs, err := a.d.Store.RunState(r.Context(), runID)
	if err != nil {
		a.unavailable(w, r, "stats", err, "run_id", runID)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, stats.Compute(rs.Calls, rs.Agents))
}

// awaitProjection returns once runID has no pending events, statsWait has
// passed or ctx is done. Only a store error is an error.
func (a *api) awaitProjection(ctx context.Context, runID string) error {
	deadline := time.Now().Add(statsWait)
	tick := time.NewTicker(statsPoll)
	defer tick.Stop()
	for {
		pending, err := a.d.Store.Pending(ctx, runID)
		if err != nil || !pending || !time.Now().Before(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

type runView struct {
	RunID          string    `json:"run_id"`
	FirstEventAt   time.Time `json:"first_event_at"`
	LastOccurredAt time.Time `json:"last_occurred_at"`
	LastReceivedAt time.Time `json:"last_received_at"`
}

func (a *api) runs(w http.ResponseWriter, r *http.Request) {
	runs, err := a.d.Store.ListRuns(r.Context(), runsLimit)
	if err != nil {
		a.unavailable(w, r, "runs", err)
		return
	}
	out := make([]runView, 0, len(runs))
	for _, run := range runs {
		out = append(out, runView{run.RunID, run.FirstEventAt, run.LastOccurredAt, run.LastReceivedAt})
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (a *api) snapshot(load live.Loader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID := r.PathValue("run_id")
		snap, err := load(r.Context(), runID)
		if err != nil {
			a.unavailable(w, r, "snapshot", err, "run_id", runID)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		httpx.WriteJSON(w, http.StatusOK, snap)
	})
}

func (a *api) config(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]float64{"sla_alert_threshold": a.d.SLAAlertThreshold})
}

func (a *api) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()
	if err := a.d.Store.Ping(ctx); err != nil {
		a.unavailable(w, r, "readyz", err)
		return
	}
	writeOK(w)
}

func writeOK(w http.ResponseWriter) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// unavailable logs a store failure and answers 503.
func (a *api) unavailable(w http.ResponseWriter, r *http.Request, op string, err error, attrs ...any) {
	a.d.Log.ErrorContext(r.Context(), "api: store error", append([]any{"op", op, "err", err,
		"request_id", httpx.RequestIDFrom(r.Context())}, attrs...)...)
	httpx.WriteError(w, http.StatusServiceUnavailable, "unavailable", "", "temporarily unavailable, retry")
}

// static serves the dashboard files with a strict CSP. It is only mounted on
// "/" and on the static FS's top-level files, so it never lists a directory.
func (a *api) static() http.Handler {
	files := http.FileServerFS(a.d.Static)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", dashboardCSP)
		files.ServeHTTP(w, r)
	})
}

// staticFiles lists the top-level regular files to serve, except index.html,
// which is served at "/" (the file server redirects /index.html there).
func staticFiles(fsys fs.FS) []string {
	entries, _ := fs.ReadDir(fsys, ".")
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() && e.Name() != "index.html" {
			names = append(names, e.Name())
		}
	}
	return names
}

func notFound(w http.ResponseWriter) {
	httpx.WriteError(w, http.StatusNotFound, "not_found", "", "not found")
}

// jsonFallback dispatches to mux, but answers the mux's own 404 and 405 as
// JSON errors. It passes r through unchanged, so AccessLog still sees the
// r.Pattern the mux sets.
func (a *api) jsonFallback(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		// The mux's handler only sets headers (Allow on a 405) and a status.
		rec := &statusOnly{header: w.Header()}
		h.ServeHTTP(rec, r)
		if rec.status != http.StatusMethodNotAllowed {
			w.Header().Del("Allow")
			notFound(w)
			return
		}
		httpx.WriteError(w, http.StatusMethodNotAllowed, "method_not_allowed", "", "method not allowed")
	})
}

// statusOnly records a status and discards the body.
type statusOnly struct {
	header http.Header
	status int
}

func (s *statusOnly) Header() http.Header         { return s.header }
func (s *statusOnly) WriteHeader(code int)        { s.status = code }
func (s *statusOnly) Write(b []byte) (int, error) { return len(b), nil }

// bearerToken returns the token of an "Authorization: Bearer <token>" header
// (scheme matched case-insensitively, RFC 7235), or "" for any other header.
func bearerToken(h string) string {
	scheme, token, found := strings.Cut(h, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}

// newGuard returns middleware that requires the dashboard token, or a no-op
// when token is empty. It accepts Authorization: Bearer, the dash_token
// cookie, or ?token=, which also sets the cookie.
func newGuard(token string) httpx.Middleware {
	if token == "" {
		return func(next http.Handler) http.Handler { return next }
	}
	want := sha256.Sum256([]byte(token))
	// Comparing digests keeps the compare constant-time regardless of length.
	ok := func(got string) bool {
		g := sha256.Sum256([]byte(got))
		return subtle.ConstantTimeCompare(g[:], want[:]) == 1
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if q := r.URL.Query().Get("token"); ok(q) {
				http.SetCookie(w, &http.Cookie{
					Name: cookieName, Value: q, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode,
					Secure: r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https",
				})
				next.ServeHTTP(w, r)
				return
			}
			bearer := bearerToken(r.Header.Get("Authorization"))
			var cookie string
			if c, err := r.Cookie(cookieName); err == nil {
				cookie = c.Value
			}
			if ok(bearer) || ok(cookie) {
				next.ServeHTTP(w, r)
				return
			}
			httpx.WriteError(w, http.StatusUnauthorized, "unauthorized", "", "invalid or missing credentials")
		})
	}
}
