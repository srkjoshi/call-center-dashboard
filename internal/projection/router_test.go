package projection

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"callcenter/internal/event"
	"callcenter/internal/obs"
)

func newTestRouter(shards, buffer int, p Processor) *Router {
	return NewRouter(shards, buffer, p, obs.NewMetrics(), slog.New(slog.DiscardHandler))
}

// goid returns the current goroutine's id, parsed from its stack header.
func goid() string {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]
	return strings.Fields(string(buf))[1]
}

type call struct {
	ev        event.Event
	goroutine string
	ctxErr    error
}

// recorder is a Processor that records every call; if gate is non-nil each
// call blocks until gate is closed.
type recorder struct {
	mu    sync.Mutex
	calls []call
	gate  chan struct{}
}

func (r *recorder) Process(ctx context.Context, ev event.Event) {
	if r.gate != nil {
		<-r.gate
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call{ev: ev, goroutine: goid(), ctxErr: ctx.Err()})
}

func (r *recorder) snapshot() []call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]call(nil), r.calls...)
}

func ev(run string, i int) event.Event {
	return event.Event{EventID: fmt.Sprintf("%s-%d", run, i), RunID: run, Type: event.CallQueued, CallID: "c1"}
}

func TestShardFor_StableAndInRange(t *testing.T) {
	if ShardFor("run-a", 8) != ShardFor("run-a", 8) {
		t.Fatal("same run mapped to different shards")
	}
	seen := map[int]int{}
	for i := range 1000 {
		s := ShardFor(fmt.Sprintf("run-%d", i), 8)
		if s < 0 || s >= 8 {
			t.Fatalf("shard %d out of range", s)
		}
		seen[s]++
	}
	if len(seen) != 8 {
		t.Fatalf("1000 runs used %d of 8 shards: %v", len(seen), seen)
	}
}

func TestRouter_SameRunSequential(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		r := newTestRouter(4, 100, rec)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.Run(ctx); close(done) }()

		runs := []string{"r1", "r2", "r3", "r4", "r5", "r6"}
		var all []event.Event
		for i := range 10 {
			for _, run := range runs {
				all = append(all, ev(run, i))
			}
		}
		r.RouteAll(all)
		synctest.Wait()
		cancel()
		<-done

		calls := rec.snapshot()
		if len(calls) != len(all) {
			t.Fatalf("processed %d, want %d", len(calls), len(all))
		}
		next := map[string]int{}
		gor := map[string]string{}
		for _, c := range calls {
			run := c.ev.RunID
			if want := fmt.Sprintf("%s-%d", run, next[run]); c.ev.EventID != want {
				t.Fatalf("run %s: got %s, want %s", run, c.ev.EventID, want)
			}
			next[run]++
			if g, ok := gor[run]; ok && g != c.goroutine {
				t.Fatalf("run %s processed on goroutines %s and %s", run, g, c.goroutine)
			}
			gor[run] = c.goroutine
		}
	})
}

func TestRouter_FullShardDrops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{gate: make(chan struct{})}
		r := newTestRouter(1, 1, rec)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.Run(ctx); close(done) }()

		if !r.Route(ev("r", 0)) {
			t.Fatal("first Route dropped")
		}
		synctest.Wait() // the worker has taken it and is blocked in Process
		if !r.Route(ev("r", 1)) {
			t.Fatal("second Route dropped; buffer has room for one")
		}
		if r.Route(ev("r", 2)) {
			t.Fatal("Route on a full shard returned true")
		}
		if n := r.Inflight(); n != 2 {
			t.Fatalf("Inflight = %d, want 2 (a dropped event is not tracked)", n)
		}
		close(rec.gate)
		synctest.Wait()
		cancel()
		<-done
		if n := len(rec.snapshot()); n != 2 {
			t.Fatalf("processed %d, want 2", n)
		}
	})
}

func TestRouter_DrainsOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		r := newTestRouter(2, 10, rec)
		for i := range 5 {
			r.Route(ev("a", i))
			r.Route(ev("b", i))
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		r.Run(ctx) // returns only after draining the buffered events

		calls := rec.snapshot()
		if len(calls) != 10 {
			t.Fatalf("drained %d, want 10", len(calls))
		}
		for _, c := range calls {
			if c.ctxErr != nil {
				t.Fatalf("drained event %s got a cancelled context: %v", c.ev.EventID, c.ctxErr)
			}
		}
		if n := r.Inflight(); n != 0 {
			t.Fatalf("Inflight after drain = %d, want 0", n)
		}
		// Routing after Run returned must not panic.
		r.Route(ev("a", 99))
	})
}

func TestRouter_DeduplicatesQueuedEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{gate: make(chan struct{})}
		r := newTestRouter(1, 10, rec)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.Run(ctx); close(done) }()

		a, b := ev("r", 0), ev("r", 1)
		if !r.Route(a) {
			t.Fatal("Route(a) dropped")
		}
		synctest.Wait() // a is blocked in Process
		if !r.Route(b) {
			t.Fatal("Route(b) dropped")
		}
		// a is being processed and b is buffered: both are on their way.
		if !r.Route(a) || !r.Route(b) {
			t.Fatal("re-routing a tracked event returned false")
		}
		if n := r.Inflight(); n != 2 {
			t.Fatalf("Inflight = %d, want 2", n)
		}
		close(rec.gate)
		synctest.Wait()
		if n := len(rec.snapshot()); n != 2 {
			t.Fatalf("processed %d, want 2 (each event once)", n)
		}
		if n := r.Inflight(); n != 0 {
			t.Fatalf("Inflight after processing = %d, want 0", n)
		}

		// After completion the event may be delivered again.
		if !r.Route(a) {
			t.Fatal("re-delivery after completion dropped")
		}
		synctest.Wait()
		cancel()
		<-done
		if n := len(rec.snapshot()); n != 3 {
			t.Fatalf("processed %d, want 3 after re-delivery", n)
		}
	})
}

// panicky panics on the events in bad and records the rest.
type panicky struct {
	recorder
	bad map[string]bool
}

func (p *panicky) Process(ctx context.Context, ev event.Event) {
	if p.bad[ev.EventID] {
		panic("boom on " + ev.EventID)
	}
	p.recorder.Process(ctx, ev)
}

func TestRouter_RecoversProcessorPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		m := obs.NewMetrics()
		p := &panicky{bad: map[string]bool{"r-0": true}}
		r := NewRouter(1, 10, p, m, slog.New(slog.NewJSONHandler(&logs, nil)))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.Run(ctx); close(done) }()

		r.Route(ev("r", 0))
		r.Route(ev("r", 1))
		synctest.Wait()
		if calls := p.snapshot(); len(calls) != 1 || calls[0].ev.EventID != "r-1" {
			t.Fatalf("processed %v, want r-1 after the panic on r-0", calls)
		}
		if n := r.Inflight(); n != 0 {
			t.Fatalf("Inflight = %d, want 0 (panicked event untracked)", n)
		}
		if got := testutil.ToFloat64(m.ProjectorErrors); got != 1 {
			t.Errorf("projector_errors_total = %v, want 1", got)
		}
		out := logs.String()
		for _, want := range []string{`"level":"ERROR"`, `"event_id":"r-0"`, `"run_id":"r"`, "boom on r-0", `"stack":"`, "panicky"} {
			if !strings.Contains(out, want) {
				t.Errorf("log missing %s: %s", want, out)
			}
		}

		// The panicked event can be routed again (e.g. by the sweeper).
		p.bad = nil
		if !r.Route(ev("r", 0)) {
			t.Fatal("re-routing the panicked event dropped")
		}
		synctest.Wait()
		cancel()
		<-done
		if n := len(p.snapshot()); n != 2 {
			t.Fatalf("processed %d, want 2", n)
		}
	})
}
