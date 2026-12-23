package live

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"callcenter/internal/httpx"
)

// retryFrame tells EventSource to reconnect 2 s after a lost connection.
const retryFrame = "retry: 2000\n\n"

// sseHandler holds the stream handler's options.
type sseHandler struct {
	shutdown <-chan struct{}
}

// SSEOption configures NewSSEHandler.
type SSEOption func(*sseHandler)

// WithShutdown ends every open stream once done is closed. http.Server.Shutdown
// does not cancel active requests, so without it an open stream holds shutdown
// up until its deadline. A nil done never fires.
func WithShutdown(done <-chan struct{}) SSEOption {
	return func(s *sseHandler) { s.shutdown = done }
}

// NewSSEHandler serves GET /api/runs/{run_id}/stream. Every connection starts
// with a full snapshot, then gets a new snapshot whenever the run changes and
// a ": ping" comment every ping interval.
func NewSSEHandler(h *Hub, load Loader, ping time.Duration, l *slog.Logger, opts ...SSEOption) http.Handler {
	var o sseHandler
	for _, opt := range opts {
		opt(&o)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID := r.PathValue("run_id")
		if runID == "" {
			httpx.WriteError(w, http.StatusBadRequest, "missing_field", "run_id", "run_id is required")
			return
		}
		if !canFlush(w) {
			l.Error("sse: response writer cannot flush", "run_id", runID)
			httpx.WriteError(w, http.StatusInternalServerError, "internal", "", "streaming unsupported")
			return
		}

		// Subscribe before loading so no change between the two is missed.
		ch, cancel := h.Subscribe(runID)
		defer cancel()
		snap, err := load(r.Context(), runID)
		if err != nil {
			l.Error("sse: load snapshot", "run_id", runID, "err", err)
			httpx.WriteError(w, http.StatusServiceUnavailable, "unavailable", "", "snapshot unavailable")
			return
		}

		hdr := w.Header()
		hdr.Set("Content-Type", "text/event-stream")
		hdr.Set("Cache-Control", "no-cache")
		hdr.Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)

		rc := http.NewResponseController(w)
		send := func(frame string) error {
			if _, err := io.WriteString(w, frame); err != nil {
				return err
			}
			return rc.Flush()
		}
		for _, frame := range []string{retryFrame, snapshotFrame(snap)} {
			if err := send(frame); err != nil {
				return
			}
		}

		ticker := time.NewTicker(ping)
		defer ticker.Stop()
		for {
			var frame string
			select {
			case <-r.Context().Done():
				return
			case <-o.shutdown:
				return
			case s := <-ch:
				frame = snapshotFrame(s)
			case <-ticker.C:
				frame = ": ping\n\n"
			}
			if err := send(frame); err != nil {
				return
			}
		}
	})
}

// snapshotFrame encodes s as one SSE event; the JSON has no newlines.
func snapshotFrame(s Snapshot) string {
	b, _ := json.Marshal(s) // a Snapshot always encodes
	return "event: snapshot\ndata: " + string(b) + "\n\n"
}

// canFlush reports whether the innermost writer, reached through Unwrap (as
// http.ResponseController does), can flush. Middleware wrappers always have a
// Flush method, so asserting on w alone would accept a writer that can't.
func canFlush(w http.ResponseWriter) bool {
	for {
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			_, ok := w.(http.Flusher)
			return ok
		}
		w = u.Unwrap()
	}
}
