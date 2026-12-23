package live

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"callcenter/internal/obs"
)

// loadTimeout bounds one snapshot load so a stalled store cannot hold a load forever.
const loadTimeout = 5 * time.Second

// Hub fans run snapshots out to subscribers. Notify marks a run changed; the
// first Notify for a run schedules one load after the coalesce window, and
// further Notifies inside the window are absorbed. At most one load per run
// is in flight: a Notify during a load marks the run dirty, and one more load
// is scheduled when it finishes. Only runs with subscribers are loaded.
type Hub struct {
	load     Loader
	coalesce time.Duration
	m        *obs.Metrics
	l        *slog.Logger

	mu       sync.Mutex
	ctx      context.Context // set by Run; nil until then
	topics   map[string]*topic
	pending  map[string]bool // a load timer is scheduled (or waits for Run)
	inflight map[string]bool // a load is running
	dirty    map[string]bool // notified while a load was running
}

type topic struct {
	subs map[*subscriber]struct{}
}

type subscriber struct{ ch chan Snapshot }

// NewHub creates a hub. Call Run to start delivering.
func NewHub(load Loader, coalesce time.Duration, m *obs.Metrics, l *slog.Logger) *Hub {
	return &Hub{
		load: load, coalesce: coalesce, m: m, l: l,
		topics: map[string]*topic{}, pending: map[string]bool{},
		inflight: map[string]bool{}, dirty: map[string]bool{},
	}
}

// Run enables loading until ctx is done; loads derive from ctx. Notifications
// that arrived before Run are delivered once it starts.
func (h *Hub) Run(ctx context.Context) {
	h.mu.Lock()
	h.ctx = ctx
	for id := range h.pending {
		h.startTimerLocked(id)
	}
	h.mu.Unlock()
	<-ctx.Done()
}

// Notify reports that runID changed. An empty runID means notifications may
// have been missed: every run with subscribers is refreshed. It never blocks
// on subscribers or the loader.
func (h *Hub) Notify(runID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if runID != "" {
		h.scheduleLocked(runID)
		return
	}
	for id := range h.topics {
		h.scheduleLocked(id)
	}
}

// NotifyCtx is Notify with the store.Notifier signature, so the projector can
// notify this process's hub directly; it never fails.
func (h *Hub) NotifyCtx(_ context.Context, runID string) error {
	h.Notify(runID)
	return nil
}

func (h *Hub) scheduleLocked(id string) {
	switch {
	case h.topics[id] == nil, h.pending[id]:
		return
	case h.inflight[id]:
		h.dirty[id] = true
		return
	}
	h.pending[id] = true
	if h.ctx != nil {
		h.startTimerLocked(id)
	}
}

func (h *Hub) startTimerLocked(id string) {
	time.AfterFunc(h.coalesce, func() { h.refresh(id) })
}

// refresh loads id's snapshot and delivers it to the run's subscribers.
func (h *Hub) refresh(id string) {
	h.mu.Lock()
	delete(h.pending, id)
	ctx := h.ctx
	if h.topics[id] == nil || ctx.Err() != nil {
		h.mu.Unlock()
		return
	}
	h.inflight[id] = true
	h.mu.Unlock()

	lctx, cancel := context.WithTimeout(ctx, loadTimeout)
	snap, err := h.load(lctx, id)
	cancel()

	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.inflight, id)
	if h.dirty[id] {
		delete(h.dirty, id)
		h.scheduleLocked(id)
	}
	if err != nil {
		h.l.Error("load snapshot", "run_id", id, "err", err)
		return
	}
	t := h.topics[id]
	if t == nil {
		return
	}
	for s := range t.subs {
		// Buffer 1, latest wins: drop the stale snapshot, then send. Only
		// this goroutine (holding mu) sends, so the send cannot block.
		select {
		case <-s.ch:
		default:
		}
		s.ch <- snap
	}
}

// Subscribe returns a channel of runID's snapshots (buffered 1, latest wins)
// and a cancel func that unsubscribes; cancel is idempotent.
func (h *Hub) Subscribe(runID string) (<-chan Snapshot, func()) {
	s := &subscriber{ch: make(chan Snapshot, 1)}
	h.mu.Lock()
	t := h.topics[runID]
	if t == nil {
		t = &topic{subs: map[*subscriber]struct{}{}}
		h.topics[runID] = t
	}
	t.subs[s] = struct{}{}
	h.mu.Unlock()
	h.m.SSEClients.Inc()

	var once sync.Once
	return s.ch, func() {
		once.Do(func() {
			h.mu.Lock()
			delete(t.subs, s)
			if len(t.subs) == 0 {
				delete(h.topics, runID)
			}
			h.mu.Unlock()
			h.m.SSEClients.Dec()
		})
	}
}
