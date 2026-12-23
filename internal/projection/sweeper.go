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
	// fullBackoff is the wait after a pass that could not route everything
	// it read, because a shard was full or the events were already queued.
	fullBackoff time.Duration
}

// NewSweeper returns a Sweeper that routes up to limit unprocessed events
// received at least olderThan ago per pass, and passes again at once while
// it keeps finding full pages, otherwise after `every`.
func NewSweeper(s store.Store, r *Router, every, olderThan time.Duration, limit int, l *slog.Logger) *Sweeper {
	return &Sweeper{s: s, r: r, every: every, olderThan: olderThan, limit: limit, l: l,
		fullBackoff: 50 * time.Millisecond}
}

// Run sweeps once immediately with no age floor (recovering after a restart),
// then with s.olderThan until ctx is done. After a pass that read a full page
// and routed all of it, the next pass starts at once, so a backlog drains as
// fast as the projectors take it; when shards are full it waits fullBackoff,
// and otherwise (including after a store error) s.every.
func (s *Sweeper) Run(ctx context.Context) {
	olderThan := time.Duration(0)
	for {
		t := time.NewTimer(s.pass(ctx, olderThan)) // fires at once for a zero wait
		olderThan = s.olderThan
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// pass routes one page of unprocessed events and returns how long to wait
// before the next pass.
func (s *Sweeper) pass(ctx context.Context, olderThan time.Duration) time.Duration {
	qctx, cancel := context.WithTimeout(ctx, opTimeout)
	evs, err := s.s.Unprocessed(qctx, olderThan, s.limit)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			s.l.Warn("sweep failed", "err", err)
		}
		return s.every
	}
	stalled := false
	for _, ev := range evs {
		switch s.r.route(ev) {
		case routeFull:
			return s.fullBackoff
		case routeDuplicate:
			// Still queued from before: the next page would start with it again.
			stalled = true
		}
	}
	switch {
	case len(evs) < s.limit:
		return s.every
	case stalled:
		return s.fullBackoff
	default:
		return 0
	}
}
