// Package obs provides the structured logger and Prometheus metrics.
package obs

import (
	"io"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// NewLogger returns a JSON slog logger writing to w at the given level.
func NewLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}

// Metrics holds every Prometheus collector the service records into.
type Metrics struct {
	Reg                *prometheus.Registry
	WebhookRequests    *prometheus.CounterVec // labels: status, type
	AckLatency         prometheus.Histogram
	BatchSize          prometheus.Histogram
	BatchCommit        prometheus.Histogram
	QueueDepth         prometheus.Gauge
	ProjectionLag      prometheus.Histogram
	ProjectorErrors    prometheus.Counter
	EventsFailed       prometheus.Counter
	SSEClients         prometheus.Gauge
	DuplicateConflicts prometheus.Counter
	HTTPDuration       *prometheus.HistogramVec // labels: route, status
	Panics             prometheus.Counter
}

// NewMetrics creates all collectors and registers them, plus the Go and
// process collectors, on a fresh registry.
func NewMetrics() *Metrics {
	m := &Metrics{
		Reg: prometheus.NewRegistry(),
		WebhookRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_requests_total", Help: "Webhook requests by response status and event type.",
		}, []string{"status", "type"}),
		AckLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "webhook_ack_latency_seconds", Help: "Time from webhook receipt to acknowledgement.",
			Buckets: prometheus.DefBuckets,
		}),
		BatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "ingest_batch_size", Help: "Events per committed ingest batch.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}),
		BatchCommit: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "ingest_batch_commit_seconds", Help: "Ingest batch commit duration.",
			Buckets: prometheus.DefBuckets,
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingest_queue_depth", Help: "Events waiting in the ingest queue.",
		}),
		ProjectionLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "projection_lag_seconds", Help: "Delay between event commit and projection.",
			Buckets: prometheus.DefBuckets,
		}),
		ProjectorErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "projector_errors_total", Help: "Projector errors.",
		}),
		EventsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_failed_total", Help: "Events that permanently failed projection.",
		}),
		SSEClients: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "sse_clients", Help: "Connected SSE clients.",
		}),
		DuplicateConflicts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "webhook_duplicate_conflicts_total", Help: "Duplicate event IDs whose payload differed.",
		}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "HTTP request duration by route pattern and status.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route", "status"}),
		Panics: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "http_panics_total", Help: "Handler panics recovered by the HTTP middleware.",
		}),
	}
	m.Reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.WebhookRequests, m.AckLatency, m.BatchSize, m.BatchCommit, m.QueueDepth,
		m.ProjectionLag, m.ProjectorErrors, m.EventsFailed, m.SSEClients,
		m.DuplicateConflicts, m.HTTPDuration, m.Panics,
	)
	return m
}
