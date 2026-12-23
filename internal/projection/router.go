// Package projection applies committed events to the read model: a sharded
// router keeps each run's events sequential, the projector applies them, and
// the sweeper re-queues whatever was dropped or left behind by a crash.
package projection

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"runtime/debug"
	"sync"

	"callcenter/internal/event"
	"callcenter/internal/obs"
)

// Processor handles one event.
type Processor interface {
	Process(ctx context.Context, ev event.Event)
}

// Router fans events out to shards by run, so a run's events are processed
// one at a time in the order routed. It tracks the IDs of events queued or
// being processed, so an event already on its way is not queued twice.
type Router struct {
	shards []chan event.Event
	p      Processor
	m      *obs.Metrics
	l      *slog.Logger

	mu     sync.Mutex
	queued map[string]struct{} // event IDs buffered or in Process
}

// NewRouter returns a router with shards goroutines, each with a buffer of
// buffer events, all handing events to p. A panic in p is logged to l and
// counted in m's projector errors.
func NewRouter(shards, buffer int, p Processor, m *obs.Metrics, l *slog.Logger) *Router {
	r := &Router{shards: make([]chan event.Event, shards), p: p, m: m, l: l, queued: map[string]struct{}{}}
	for i := range r.shards {
		r.shards[i] = make(chan event.Event, buffer)
	}
	return r
}

// ShardFor maps runID to a shard in [0, shards): fnv32a(runID) % shards.
func ShardFor(runID string, shards int) int {
	h := fnv.New32a()
	h.Write([]byte(runID))
	return int(h.Sum32() % uint32(shards))
}

// routeResult is what route did with an event.
type routeResult int

const (
	routeQueued    routeResult = iota // newly queued on its shard
	routeDuplicate                    // already queued or being processed
	routeFull                         // shard full; dropped
)

// Route queues ev on its run's shard without blocking. It returns true if ev
// was queued or is already queued or being processed, and false when the
// shard is full and ev was dropped; the sweeper picks it up later.
func (r *Router) Route(ev event.Event) bool {
	return r.route(ev) != routeFull
}

func (r *Router) route(ev event.Event) routeResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.queued[ev.EventID]; ok {
		return routeDuplicate
	}
	select {
	case r.shards[ShardFor(ev.RunID, len(r.shards))] <- ev:
		// Still under the lock, so the worker can't untrack ev before it is tracked.
		r.queued[ev.EventID] = struct{}{}
		return routeQueued
	default:
		return routeFull
	}
}

// Inflight returns how many events are queued or being processed.
func (r *Router) Inflight() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.queued)
}

// process hands ev to the Processor and then stops tracking it, so a later
// delivery of the same event is queued again. A panic in the Processor is
// logged and counted, and the shard goes on with its next event; the event
// stays unprocessed, so the sweeper retries it.
func (r *Router) process(ctx context.Context, ev event.Event) {
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.queued, ev.EventID)
	}()
	defer func() {
		if v := recover(); v != nil {
			r.m.ProjectorErrors.Inc()
			r.l.Error("projector panic", "event_id", ev.EventID, "run_id", ev.RunID,
				"panic", fmt.Sprint(v), "stack", string(debug.Stack()))
		}
	}()
	r.p.Process(ctx, ev)
}

// RouteAll routes each of evs. It fits the Batcher's onCommitted hook.
func (r *Router) RouteAll(evs []event.Event) {
	for _, ev := range evs {
		r.Route(ev)
	}
}

// Run processes every shard on its own goroutine until ctx is done, then
// processes what is already buffered and returns. The shard channels are
// never closed, so Route stays safe after Run returns.
func (r *Router) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, ch := range r.shards {
		wg.Go(func() { r.work(ctx, ch) })
	}
	wg.Wait()
}

func (r *Router) work(ctx context.Context, ch chan event.Event) {
	for ctx.Err() == nil {
		select {
		case ev := <-ch:
			r.process(ctx, ev)
		case <-ctx.Done():
		}
	}
	// Drain with a context that is not cancelled, so buffered events are
	// still applied; the Processor bounds each one itself.
	drain := context.WithoutCancel(ctx)
	for {
		select {
		case ev := <-ch:
			r.process(drain, ev)
		default:
			return
		}
	}
}
