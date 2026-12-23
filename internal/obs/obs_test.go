package obs

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
)

func TestNewLoggerWritesJSONWithoutSource(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(&buf, slog.LevelInfo)
	l.Debug("hidden")
	l.Info("hello", "k", "v")

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("want exactly one JSON line, got %q: %v", buf.String(), err)
	}
	if rec["msg"] != "hello" || rec["k"] != "v" || rec["level"] != "INFO" {
		t.Fatalf("unexpected record %v", rec)
	}
	if _, ok := rec[slog.SourceKey]; ok {
		t.Fatalf("source attr must be absent: %v", rec)
	}
}

func TestNewMetricsRegistersAll(t *testing.T) {
	m := NewMetrics()
	m.WebhookRequests.WithLabelValues("202", "call_started").Inc()
	m.AckLatency.Observe(0.01)
	m.BatchSize.Observe(10)
	m.BatchCommit.Observe(0.002)
	m.QueueDepth.Set(3)
	m.ProjectionLag.Observe(0.1)
	m.ProjectorErrors.Inc()
	m.EventsFailed.Inc()
	m.SSEClients.Inc()
	m.HTTPDuration.WithLabelValues("GET /x", "200").Observe(0.001)
	m.Panics.Inc()

	fams, err := m.Reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, f := range fams {
		got[f.GetName()] = true
	}
	for _, name := range []string{
		"webhook_requests_total", "webhook_ack_latency_seconds", "ingest_batch_size",
		"ingest_batch_commit_seconds", "ingest_queue_depth", "projection_lag_seconds",
		"projector_errors_total", "events_failed_total", "sse_clients",
		"http_request_duration_seconds",
		"http_panics_total", "go_goroutines",
	} {
		if !got[name] {
			t.Errorf("metric %q not gathered", name)
		}
	}
	// Nothing detects payload conflicts on duplicates, so no counter claims to.
	if got["webhook_duplicate_conflicts_total"] {
		t.Error("webhook_duplicate_conflicts_total is registered but nothing increments it")
	}
}
