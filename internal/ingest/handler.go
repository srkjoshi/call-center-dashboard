package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"callcenter/internal/auth"
	"callcenter/internal/event"
	"callcenter/internal/httpx"
	"callcenter/internal/obs"
)

// Submitter commits one event; *Batcher implements it.
type Submitter interface {
	Submit(ctx context.Context, ev event.Event) (Result, error)
}

// Option configures NewHandler.
type Option func(*handler)

// WithWWWAuthenticate sets the WWW-Authenticate header sent with every 401.
func WithWWWAuthenticate(v string) Option {
	return func(h *handler) { h.wwwAuth = v }
}

// logBodyLimit caps how much of a rejected body a 400 log line carries.
const logBodyLimit = 256

type handler struct {
	auth       auth.Authenticator
	sub        Submitter
	ackTimeout time.Duration
	m          *obs.Metrics
	l          *slog.Logger
	wwwAuth    string
	decode     func([]byte) (event.Event, error)
}

// NewHandler returns the webhook endpoint: it authenticates the raw body,
// decodes it, submits it and answers only once the event is committed (or
// definitively not). Bodies must already be capped by httpx.BodyLimit.
func NewHandler(a auth.Authenticator, s Submitter, ackTimeout time.Duration, m *obs.Metrics, l *slog.Logger, opts ...Option) http.Handler {
	h := &handler{auth: a, sub: s, ackTimeout: ackTimeout, m: m, l: l, decode: event.Decode}
	for _, o := range opts {
		o(h)
	}
	return h
}

// reply describes one response, for writing, metrics and logging.
type reply struct {
	status   int
	typ      string // metric label: a known event type, "other" (unknown type) or "unknown" (not decoded)
	code     string // error code, or the success status
	field    string
	message  string
	eventID  string
	logBody  []byte // set for 400s
	err      error  // logged, never sent
	canceled bool   // client went away: log at debug
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rp := h.handle(w, r, start)

	if rp.status < 300 {
		httpx.WriteJSON(w, rp.status, map[string]string{"status": rp.code, "event_id": rp.eventID})
	} else {
		httpx.WriteError(w, rp.status, rp.code, rp.field, rp.message)
	}
	h.m.WebhookRequests.WithLabelValues(strconv.Itoa(rp.status), rp.typ).Inc()
	h.log(r.Context(), rp)
}

// handle runs the pipeline and sets any response headers; ServeHTTP writes the body.
func (h *handler) handle(w http.ResponseWriter, r *http.Request, start time.Time) reply {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		return reply{status: http.StatusMethodNotAllowed, typ: "unknown", code: "method_not_allowed", message: "method not allowed"}
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		if httpx.IsTooLarge(err) {
			return reply{status: http.StatusRequestEntityTooLarge, typ: "unknown", code: "payload_too_large", message: "request body exceeds 1 MiB"}
		}
		return reply{status: http.StatusBadRequest, typ: "unknown", code: event.CodeInvalidJSON, message: "could not read request body", err: err}
	}

	if err := h.auth.Authenticate(r.Header, body); err != nil {
		if h.wwwAuth != "" {
			w.Header().Set("WWW-Authenticate", h.wwwAuth)
		}
		return reply{status: http.StatusUnauthorized, typ: "unknown", code: "unauthorized", message: "invalid or missing credentials", err: err}
	}

	ev, err := h.decode(body)
	if errors.Is(err, event.ErrUnknownType) {
		// Never label with the sender's raw type: that would be unbounded cardinality.
		return reply{status: http.StatusOK, typ: "other", code: "ignored", eventID: ev.EventID}
	}
	if err != nil {
		var verr *event.ValidationError
		if !errors.As(err, &verr) {
			return reply{status: http.StatusInternalServerError, typ: "unknown", code: "internal", message: "internal error", err: err}
		}
		return reply{status: http.StatusBadRequest, typ: "unknown", code: verr.Code, field: verr.Field, message: verr.Error(), logBody: body}
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.ackTimeout)
	res, err := h.sub.Submit(ctx, ev)
	cancel()
	h.m.AckLatency.Observe(time.Since(start).Seconds())

	rp := reply{typ: string(ev.Type), eventID: ev.EventID} // Decode succeeded, so one of the five known types
	switch {
	case err == nil && res == Accepted: // err first: the Result is meaningless when err != nil
		rp.status, rp.code = http.StatusAccepted, "accepted"
	case err == nil:
		rp.status, rp.code = http.StatusOK, "duplicate"
	case errors.Is(err, ErrOverloaded), errors.Is(err, ErrUnavailable),
		errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		w.Header().Set("Retry-After", "1")
		rp.status, rp.code, rp.message, rp.err = http.StatusServiceUnavailable, "unavailable", "temporarily unavailable, retry", err
		rp.canceled = errors.Is(err, context.Canceled)
	default:
		rp.status, rp.code, rp.message, rp.err = http.StatusInternalServerError, "internal", "internal error", err
	}
	return rp
}

// log writes one line per non-2xx response. It never logs headers.
func (h *handler) log(ctx context.Context, rp reply) {
	if rp.status < 300 {
		return
	}
	level := slog.LevelWarn
	switch {
	case rp.canceled:
		level = slog.LevelDebug
	case rp.status >= 500 && rp.status != http.StatusServiceUnavailable:
		level = slog.LevelError
	}
	attrs := []slog.Attr{
		slog.String("request_id", httpx.RequestIDFrom(ctx)),
		slog.Int("status", rp.status),
		slog.String("code", rp.code),
	}
	if rp.eventID != "" {
		attrs = append(attrs, slog.String("event_id", rp.eventID))
	}
	if rp.err != nil {
		attrs = append(attrs, slog.String("err", rp.err.Error()))
	}
	if rp.logBody != nil {
		attrs = append(attrs, slog.String("body", string(rp.logBody[:min(len(rp.logBody), logBodyLimit)])))
	}
	h.l.LogAttrs(ctx, level, "webhook rejected", attrs...)
}
