package projection

import (
	"context"
	"log/slog"
	"time"

	"callcenter/internal/store"
)

// Sweeper re-routes events the store still holds as unprocessed: ones a full
// shard dropped, ones whose projection failed, and ones a crash left behind.
type Sweeper struct {
	s         store.Store
	r         *Router
	every     time.Duration
	olderThan time.Duration
	limit     int
	l         *slog.Logger
}

// NewSweeper returns a Sweeper that, every `every`, routes up to limit
// unprocessed events received at least olderThan ago.
func NewSweeper(s store.Store, r *Router, every, olderThan time.Duration, limit int, l *slog.Logger) *Sweeper {
	return &Sweeper{s: s, r: r, every: every, olderThan: olderThan, limit: limit, l: l}
}

// Run sweeps once immediately with no age floor (recovering after a restart),
// then every s.every with s.olderThan, until ctx is done.
func (s *Sweeper) Run(ctx context.Context) {
	s.pass(ctx, 0)
	t := time.NewTicker(s.every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.pass(ctx, s.olderThan)
		}
	}
}

func (s *Sweeper) pass(ctx context.Context, olderThan time.Duration) {
	evs, err := s.s.Unprocessed(ctx, olderThan, s.limit)
	if err != nil {
		s.l.Warn("sweep failed", "err", err)
		return
	}
	s.r.RouteAll(evs)
}
