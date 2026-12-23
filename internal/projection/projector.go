package projection

import (
	"context"
	"log/slog"
	"time"

	"callcenter/internal/event"
	"callcenter/internal/obs"
	"callcenter/internal/store"
)

// opTimeout bounds each store or notifier call made for one event.
const opTimeout = 5 * time.Second

// Projector applies events to the store and announces changed runs.
type Projector struct {
	s store.Store
	n store.Notifier
	m *obs.Metrics
	l *slog.Logger
}

// NewProjector returns a Projector over s that notifies n.
func NewProjector(s store.Store, n store.Notifier, m *obs.Metrics, l *slog.Logger) *Projector {
	return &Projector{s: s, n: n, m: m, l: l}
}

// Process projects ev. On failure it counts an attempt (the sweeper retries
// until store.MaxAttempts); on success it records the lag and notifies
// listeners. If ctx is cancelled it gives up without counting an attempt.
func (p *Projector) Process(ctx context.Context, ev event.Event) {
	if err := p.project(ctx, ev); err != nil {
		if ctx.Err() != nil {
			return // shutting down: not the event's fault
		}
		p.m.ProjectorErrors.Inc()
		p.l.Warn("projection failed", "event_id", ev.EventID, "err", err)
		p.markFailed(ctx, ev)
		return
	}
	if !ev.ReceivedAt.IsZero() {
		p.m.ProjectionLag.Observe(time.Since(ev.ReceivedAt).Seconds())
	}
	nctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if err := p.n.Notify(nctx, ev.RunID); err != nil {
		p.l.Warn("notify failed", "run_id", ev.RunID, "err", err)
	}
}

func (p *Projector) project(ctx context.Context, ev event.Event) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	return p.s.Project(ctx, ev)
}

func (p *Projector) markFailed(ctx context.Context, ev event.Event) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	failed, err := p.s.MarkAttemptFailed(ctx, ev.EventID)
	if err != nil {
		p.l.Warn("mark attempt failed", "event_id", ev.EventID, "err", err)
		return
	}
	if failed {
		p.m.EventsFailed.Inc()
		p.l.Error("event failed permanently", "event_id", ev.EventID, "run_id", ev.RunID, "type", ev.Type)
	}
}
