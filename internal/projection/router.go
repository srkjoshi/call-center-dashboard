// Package projection applies committed events to the read model: a sharded
// router keeps each run's events sequential, the projector applies them, and
// the sweeper re-queues whatever was dropped or left behind by a crash.
package projection

import (
	"context"
	"hash/fnv"
	"sync"

	"callcenter/internal/event"
)

// Processor handles one event.
type Processor interface {
	Process(ctx context.Context, ev event.Event)
}

// Router fans events out to shards by run, so a run's events are processed
// one at a time in the order routed.
type Router struct {
	shards []chan event.Event
	p      Processor
}

// NewRouter returns a router with shards goroutines, each with a buffer of
// buffer events, all handing events to p.
func NewRouter(shards, buffer int, p Processor) *Router {
	r := &Router{shards: make([]chan event.Event, shards), p: p}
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

// Route queues ev on its run's shard without blocking. It returns false when
// the shard is full and ev was dropped; the sweeper picks it up later.
func (r *Router) Route(ev event.Event) bool {
	select {
	case r.shards[ShardFor(ev.RunID, len(r.shards))] <- ev:
		return true
	default:
		return false
	}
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
			r.p.Process(ctx, ev)
		case <-ctx.Done():
		}
	}
	// Drain with a context that is not cancelled, so buffered events are
	// still applied; the Processor bounds each one itself.
	drain := context.WithoutCancel(ctx)
	for {
		select {
		case ev := <-ch:
			r.p.Process(drain, ev)
		default:
			return
		}
	}
}
