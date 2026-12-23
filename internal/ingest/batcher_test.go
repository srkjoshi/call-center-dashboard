package ingest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"callcenter/internal/event"
	"callcenter/internal/obs"
)

// fakeLog is an EventLog that records batches, deduplicates across batches,
// and can be told to block (until release is closed) or to fail the next call.
type fakeLog struct {
	mu      sync.Mutex
	seen    map[string]bool
	batches [][]event.Event
	failErr error         // returned once by the next call
	entered chan struct{} // if non-nil, receives a value when a call starts
	release chan struct{} // if non-nil, calls block until it is closed
}

func newFakeLog() *fakeLog { return &fakeLog{seen: map[string]bool{}} }

func (f *fakeLog) InsertBatch(_ context.Context, evs []event.Event) ([]bool, error) {
	if f.entered != nil {
		f.entered <- struct{}{}
	}
	if f.release != nil {
		<-f.release
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, append([]event.Event(nil), evs...))
	if err := f.failErr; err != nil {
		f.failErr = nil
		return nil, err
	}
	ids := map[string]bool{}
	out := make([]bool, len(evs))
	for i, ev := range evs {
		if ids[ev.EventID] {
			panic("InsertBatch called with duplicate EventID " + ev.EventID)
		}
		ids[ev.EventID] = true
		out[i] = !f.seen[ev.EventID]
		f.seen[ev.EventID] = true
	}
	return out, nil
}

func (f *fakeLog) recorded() [][]event.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]event.Event(nil), f.batches...)
}

type harness struct {
	b       *Batcher
	log     *fakeLog
	m       *obs.Metrics
	logs    *bytes.Buffer
	cancel  context.CancelFunc
	stopped chan struct{}

	mu        sync.Mutex
	committed [][]event.Event
}

// newHarness builds a Batcher; it does not start Run (see start).
func newHarness(t *testing.T, o BatcherOptions, withHook bool) *harness {
	t.Helper()
	h := &harness{log: newFakeLog(), m: obs.NewMetrics(), logs: &bytes.Buffer{}}
	var hook func([]event.Event)
	if withHook {
		hook = func(evs []event.Event) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.committed = append(h.committed, evs)
		}
	}
	h.b = NewBatcher(h.log, o, h.m, slog.New(slog.NewJSONHandler(h.logs, nil)), hook)
	return h
}

func (h *harness) start(ctx context.Context) {
	ctx, h.cancel = context.WithCancel(ctx)
	h.stopped = make(chan struct{})
	go func() {
		defer close(h.stopped)
		h.b.Run(ctx)
	}()
}

func (h *harness) stop() {
	h.cancel()
	<-h.stopped
}

type outcome struct {
	res Result
	err error
}

// submitAsync submits ev in a new goroutine and returns a channel for its outcome.
func (h *harness) submitAsync(ctx context.Context, ev event.Event) <-chan outcome {
	ch := make(chan outcome, 1)
	go func() {
		r, err := h.b.Submit(ctx, ev)
		ch <- outcome{r, err}
	}()
	return ch
}

func ev(id string) event.Event {
	return event.Event{EventID: id, RunID: "run-1", Type: event.CallQueued}
}

var opts = BatcherOptions{MaxBatch: 100, MaxWait: 20 * time.Millisecond, QueueSize: 100}

func TestBatcher_GroupsWithinMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, opts, true)
		h.start(t.Context())
		defer h.stop()

		start := time.Now()
		var outs []<-chan outcome
		for i := range 50 {
			outs = append(outs, h.submitAsync(t.Context(), ev(strings.Repeat("e", i+1))))
		}
		for _, ch := range outs {
			o := <-ch
			if o.err != nil || o.res != Accepted {
				t.Fatalf("got (%v, %v), want (Accepted, nil)", o.res, o.err)
			}
		}
		if got := len(h.log.recorded()); got != 1 {
			t.Fatalf("InsertBatch calls = %d, want 1", got)
		}
		if got := len(h.log.recorded()[0]); got != 50 {
			t.Fatalf("batch size = %d, want 50", got)
		}
		if waited := time.Since(start); waited != 20*time.Millisecond {
			t.Fatalf("batch committed after %v, want MaxWait (20ms)", waited)
		}
		for _, e := range h.log.recorded()[0] {
			if e.ReceivedAt.IsZero() || e.ReceivedAt.Location() != time.UTC {
				t.Fatalf("ReceivedAt = %v, want a UTC submit time", e.ReceivedAt)
			}
		}
		if got := testutil.ToFloat64(h.m.QueueDepth); got != 0 {
			t.Fatalf("QueueDepth = %v, want 0 after the batch", got)
		}
	})
}

func TestBatcher_SplitsAtMaxBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, BatcherOptions{MaxBatch: 10, MaxWait: 20 * time.Millisecond, QueueSize: 100}, true)
		h.start(t.Context())
		defer h.stop()

		var outs []<-chan outcome
		for i := range 25 {
			outs = append(outs, h.submitAsync(t.Context(), ev(strings.Repeat("e", i+1))))
		}
		for _, ch := range outs {
			if o := <-ch; o.err != nil || o.res != Accepted {
				t.Fatalf("got (%v, %v), want (Accepted, nil)", o.res, o.err)
			}
		}
		batches := h.log.recorded()
		if len(batches) != 3 {
			t.Fatalf("InsertBatch calls = %d, want 3", len(batches))
		}
		total := 0
		for _, b := range batches {
			if len(b) > 10 {
				t.Fatalf("batch of %d exceeds MaxBatch 10", len(b))
			}
			total += len(b)
		}
		if total != 25 {
			t.Fatalf("events committed = %d, want 25", total)
		}
	})
}

func TestBatcher_InBatchDuplicateCollapsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, opts, true)
		h.start(t.Context())
		defer h.stop()

		a, b := h.submitAsync(t.Context(), ev("x")), h.submitAsync(t.Context(), ev("x"))
		oa, ob := <-a, <-b
		if oa.err != nil || ob.err != nil {
			t.Fatalf("errors: %v, %v", oa.err, ob.err)
		}
		if got := map[Result]int{oa.res: 1, ob.res: 1}; got[Accepted] != 1 || got[Duplicate] != 1 {
			t.Fatalf("results = {%v, %v}, want {Accepted, Duplicate}", oa.res, ob.res)
		}
		batches := h.log.recorded()
		if len(batches) != 1 || len(batches[0]) != 1 {
			t.Fatalf("batches = %v, want one batch with one event", batches)
		}
	})
}

func TestBatcher_StoreDuplicate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, opts, true)
		h.log.seen["x"] = true
		h.start(t.Context())
		defer h.stop()

		r, err := h.b.Submit(t.Context(), ev("x"))
		if err != nil || r != Duplicate {
			t.Fatalf("got (%v, %v), want (Duplicate, nil)", r, err)
		}
	})
}

func TestBatcher_StoreErrorFailsWholeBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, opts, true)
		storeErr := errors.New("connection refused")
		h.log.failErr = storeErr
		h.start(t.Context())
		defer h.stop()

		var outs []<-chan outcome
		for _, id := range []string{"a", "b", "c"} {
			outs = append(outs, h.submitAsync(t.Context(), ev(id)))
		}
		for _, ch := range outs {
			o := <-ch
			if !errors.Is(o.err, ErrUnavailable) || !errors.Is(o.err, storeErr) {
				t.Fatalf("err = %v, want ErrUnavailable wrapping the store error", o.err)
			}
		}
		if len(h.log.recorded()) != 1 {
			t.Fatalf("InsertBatch calls = %d, want 1 (no in-process retry)", len(h.log.recorded()))
		}
		if !strings.Contains(h.logs.String(), `"batch_size":3`) {
			t.Fatalf("log %q lacks batch_size 3", h.logs.String())
		}
		h.mu.Lock()
		n := len(h.committed)
		h.mu.Unlock()
		if n != 0 {
			t.Fatalf("onCommitted called %d times for a failed batch", n)
		}

		if r, err := h.b.Submit(t.Context(), ev("a")); err != nil || r != Accepted {
			t.Fatalf("next batch got (%v, %v), want (Accepted, nil)", r, err)
		}
	})
}

func TestBatcher_Overloaded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, BatcherOptions{MaxBatch: 10, MaxWait: 20 * time.Millisecond, QueueSize: 1}, true)
		h.log.entered = make(chan struct{}, 10)
		h.log.release = make(chan struct{})
		h.start(t.Context())
		defer h.stop()

		first := h.submitAsync(t.Context(), ev("1"))
		<-h.log.entered // the writer holds event 1 and is blocked in InsertBatch
		second := h.submitAsync(t.Context(), ev("2"))
		synctest.Wait() // event 2 now fills the queue

		for _, id := range []string{"3", "4"} {
			if _, err := h.b.Submit(t.Context(), ev(id)); !errors.Is(err, ErrOverloaded) {
				t.Fatalf("Submit(%s) err = %v, want ErrOverloaded", id, err)
			}
		}
		close(h.log.release)
		for _, ch := range []<-chan outcome{first, second} {
			if o := <-ch; o.err != nil || o.res != Accepted {
				t.Fatalf("got (%v, %v), want (Accepted, nil)", o.res, o.err)
			}
		}
	})
}

func TestBatcher_ContextTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, opts, true)
		h.log.release = make(chan struct{})
		h.start(t.Context())
		defer h.stop()

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		if _, err := h.b.Submit(ctx, ev("x")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		if waited := time.Since(start); waited != 50*time.Millisecond {
			t.Fatalf("Submit returned after %v, want 50ms", waited)
		}

		// The commit is not cancelled by the waiter giving up: it completes,
		// and a vendor retry sees a duplicate.
		close(h.log.release)
		if r, err := h.b.Submit(t.Context(), ev("x")); err != nil || r != Duplicate {
			t.Fatalf("retry got (%v, %v), want (Duplicate, nil)", r, err)
		}
	})
}

func TestBatcher_OnCommittedOnlyNewEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, opts, true)
		h.log.seen["old"] = true

		// Enqueue in a known order before the writer starts.
		var outs []<-chan outcome
		for _, id := range []string{"b", "old", "a", "b", "c"} {
			outs = append(outs, h.submitAsync(t.Context(), ev(id)))
			synctest.Wait()
		}
		h.start(t.Context())
		defer h.stop()
		for _, ch := range outs {
			if o := <-ch; o.err != nil {
				t.Fatalf("err = %v", o.err)
			}
		}
		synctest.Wait() // replies go out before onCommitted runs

		h.mu.Lock()
		defer h.mu.Unlock()
		if len(h.committed) != 1 {
			t.Fatalf("onCommitted calls = %d, want 1", len(h.committed))
		}
		var ids []string
		for _, e := range h.committed[0] {
			ids = append(ids, e.EventID)
		}
		if got := strings.Join(ids, ","); got != "b,a,c" {
			t.Fatalf("onCommitted got %s, want b,a,c (new events in submit order)", got)
		}
	})
}

func TestBatcher_FlushOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, BatcherOptions{MaxBatch: 2, MaxWait: time.Hour, QueueSize: 10}, false)
		var outs []<-chan outcome
		for _, id := range []string{"a", "b", "c", "d", "e"} {
			outs = append(outs, h.submitAsync(t.Context(), ev(id)))
		}
		synctest.Wait()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		h.b.Run(ctx) // returns only after the queue is flushed

		total := 0
		for _, b := range h.log.recorded() {
			total += len(b)
		}
		if total != 5 {
			t.Fatalf("committed %d events before Run returned, want 5", total)
		}
		for _, ch := range outs {
			if o := <-ch; o.err != nil || o.res != Accepted {
				t.Fatalf("got (%v, %v), want (Accepted, nil)", o.res, o.err)
			}
		}
		if _, err := h.b.Submit(t.Context(), ev("late")); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Submit after shutdown err = %v, want ErrUnavailable", err)
		}
	})
}

func TestBatcher_ShutdownDuringGather(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, BatcherOptions{MaxBatch: 10, MaxWait: time.Hour, QueueSize: 10}, true)
		h.start(t.Context())

		out := h.submitAsync(t.Context(), ev("a"))
		synctest.Wait() // the writer is gathering, waiting on the hour-long timer
		start := time.Now()
		h.stop()
		if time.Since(start) != 0 {
			t.Fatalf("shutdown waited for MaxWait")
		}
		if o := <-out; o.err != nil || o.res != Accepted {
			t.Fatalf("got (%v, %v), want (Accepted, nil)", o.res, o.err)
		}
	})
}
