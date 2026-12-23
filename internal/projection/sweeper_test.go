package projection

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"callcenter/internal/event"
	"callcenter/internal/store"
	"callcenter/internal/store/memstore"
)

// projecting is a Processor that projects into s and records event IDs.
type projecting struct {
	s   store.Store
	mu  sync.Mutex
	ids []string
}

func (p *projecting) Process(ctx context.Context, ev event.Event) {
	if err := p.s.Project(ctx, ev); err != nil {
		panic(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ids = append(p.ids, ev.EventID)
}

func (p *projecting) seen() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.ids...)
}

func TestSweeper_StartupPassThenPeriodic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		ms := memstore.New()
		if _, err := ms.InsertBatch(ctx, []event.Event{queued("a"), queued("b"), queued("c")}); err != nil {
			t.Fatal(err)
		}
		proc := &projecting{s: ms}
		r := newTestRouter(2, 10, proc)
		l, logs := newLogger()
		sw := NewSweeper(ms, r, time.Second, 500*time.Millisecond, 100, l)

		var wg sync.WaitGroup
		wg.Go(func() { r.Run(ctx) })
		wg.Go(func() { sw.Run(ctx) })

		synctest.Wait()
		if got := proc.seen(); len(got) != 3 {
			t.Fatalf("startup pass routed %v, want a, b, c", got)
		}

		if _, err := ms.InsertBatch(ctx, []event.Event{queued("d")}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second - time.Millisecond)
		synctest.Wait()
		if got := proc.seen(); len(got) != 3 {
			t.Fatalf("routed before the first tick: %v", got)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := proc.seen(); len(got) != 4 || got[3] != "d" {
			t.Fatalf("periodic pass routed %v, want d appended", got)
		}

		cancel()
		wg.Wait()
		if logs.Len() != 0 {
			t.Fatalf("unexpected logs: %s", logs)
		}
	})
}

// erroringStore counts Unprocessed calls and always fails them.
type erroringStore struct {
	*memstore.Store
	mu    sync.Mutex
	calls []time.Duration
}

func (e *erroringStore) Unprocessed(_ context.Context, olderThan time.Duration, _ int) ([]event.Event, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, olderThan)
	return nil, errors.New("conn reset")
}

func TestSweeper_StoreErrorContinues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		es := &erroringStore{Store: memstore.New()}
		l, logs := newLogger()
		sw := NewSweeper(es, newTestRouter(1, 1, &recorder{}), time.Second, 2*time.Second, 500, l)
		done := make(chan struct{})
		go func() { sw.Run(ctx); close(done) }()

		time.Sleep(2 * time.Second)
		synctest.Wait()
		cancel()
		<-done

		es.mu.Lock()
		defer es.mu.Unlock()
		if want := []time.Duration{0, 2 * time.Second, 2 * time.Second}; len(es.calls) != 3 || es.calls[0] != want[0] || es.calls[1] != want[1] || es.calls[2] != want[2] {
			t.Fatalf("Unprocessed calls %v, want %v", es.calls, want)
		}
		if n := strings.Count(logs.String(), `"level":"WARN"`); n != 3 || !strings.Contains(logs.String(), "conn reset") {
			t.Fatalf("want 3 WARN logs with the error, got: %s", logs)
		}
	})
}

// sweepCall records one Unprocessed call.
type sweepCall struct {
	at        time.Duration // since the test started
	olderThan time.Duration
	limit     int
}

// scriptedStore answers Unprocessed with batches[i] on the i-th call (none
// after the script runs out) and records every call.
type scriptedStore struct {
	*memstore.Store
	start   time.Time
	batches [][]event.Event
	mu      sync.Mutex
	calls   []sweepCall
}

func newScripted(batches ...[]event.Event) *scriptedStore {
	return &scriptedStore{Store: memstore.New(), start: time.Now(), batches: batches}
}

func (s *scriptedStore) Unprocessed(_ context.Context, olderThan time.Duration, limit int) ([]event.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, sweepCall{at: time.Since(s.start), olderThan: olderThan, limit: limit})
	if len(s.calls) > len(s.batches) {
		return nil, nil
	}
	return s.batches[len(s.calls)-1], nil
}

func (s *scriptedStore) recorded() []sweepCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]sweepCall(nil), s.calls...)
}

// events returns n events of run, numbered from first.
func events(run string, first, n int) []event.Event {
	evs := make([]event.Event, n)
	for i := range evs {
		evs[i] = ev(run, first+i)
	}
	return evs
}

// runSweeper runs sw until the returned stop is called.
func runSweeper(t *testing.T, sw *Sweeper) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { sw.Run(ctx); close(done) }()
	return func() { cancel(); <-done }
}

func TestSweeper_FullPassesRunBackToBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := newScripted(events("r", 0, 3), events("r", 3, 3), events("r", 6, 1))
		r := newTestRouter(1, 100, &recorder{}) // not running: events stay queued
		l, logs := newLogger()
		stop := runSweeper(t, NewSweeper(ss, r, time.Second, 2*time.Second, 3, l))

		synctest.Wait()
		want := []sweepCall{{0, 0, 3}, {0, 2 * time.Second, 3}, {0, 2 * time.Second, 3}}
		if got := ss.recorded(); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("calls %v, want %v (three passes, no wait)", got, want)
		}
		time.Sleep(time.Second - time.Millisecond)
		synctest.Wait()
		if n := len(ss.recorded()); n != 3 {
			t.Fatalf("%d calls before every elapsed, want 3", n)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := ss.recorded(); len(got) != 4 || got[3].at != time.Second {
			t.Fatalf("calls %v, want a fourth at 1s", got)
		}
		stop()
		if n := r.Inflight(); n != 7 {
			t.Fatalf("routed %d events, want 7", n)
		}
		if logs.Len() != 0 {
			t.Fatalf("unexpected logs: %s", logs)
		}
	})
}

func TestSweeper_FullShardBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := newScripted(events("r", 0, 3))
		r := newTestRouter(1, 1, &recorder{}) // not running: room for one event
		sw := NewSweeper(ss, r, time.Second, 2*time.Second, 3, slog.New(slog.DiscardHandler))
		if sw.fullBackoff != 50*time.Millisecond {
			t.Fatalf("fullBackoff = %v, want 50ms", sw.fullBackoff)
		}
		sw.fullBackoff = 70 * time.Millisecond
		stop := runSweeper(t, sw)

		time.Sleep(70*time.Millisecond - time.Nanosecond)
		synctest.Wait()
		if n := len(ss.recorded()); n != 1 {
			t.Fatalf("%d calls before fullBackoff, want 1", n)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if got := ss.recorded(); len(got) != 2 || got[1].at != 70*time.Millisecond {
			t.Fatalf("calls %v, want a retry after fullBackoff", got)
		}
		stop()
	})
}

func TestSweeper_AlreadyQueuedBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		evs := events("r", 0, 3)
		ss := newScripted(evs, evs)
		r := newTestRouter(1, 100, &recorder{}) // not running: events stay queued
		sw := NewSweeper(ss, r, time.Second, 2*time.Second, 3, slog.New(slog.DiscardHandler))
		stop := runSweeper(t, sw)

		// The second pass returns a full page of events that are all still
		// queued; re-querying at once would only return them again.
		time.Sleep(sw.fullBackoff)
		synctest.Wait()
		got := ss.recorded()
		stop()
		if len(got) != 3 || got[1].at != 0 || got[2].at != sw.fullBackoff {
			t.Fatalf("calls %v, want two at 0 and one after fullBackoff", got)
		}
		if n := r.Inflight(); n != 3 {
			t.Fatalf("Inflight = %d, want 3", n)
		}
	})
}

// blockingStore's Unprocessed waits for its context to end.
type blockingStore struct{ *memstore.Store }

func (blockingStore) Unprocessed(ctx context.Context, _ time.Duration, _ int) ([]event.Event, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestSweeper_UnprocessedTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, logs := newLogger()
		stop := runSweeper(t, NewSweeper(blockingStore{memstore.New()}, newTestRouter(1, 1, &recorder{}), time.Second, 2*time.Second, 500, l))
		time.Sleep(opTimeout)
		synctest.Wait()
		if !strings.Contains(logs.String(), `"level":"WARN"`) || !strings.Contains(logs.String(), "deadline exceeded") {
			t.Fatalf("want a WARN with the timeout after %v, got: %s", opTimeout, logs)
		}
		stop()
	})
}

func TestSweeper_CancelDuringPassLogsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, logs := newLogger()
		stop := runSweeper(t, NewSweeper(blockingStore{memstore.New()}, newTestRouter(1, 1, &recorder{}), time.Second, 2*time.Second, 500, l))
		synctest.Wait() // blocked in the startup pass
		stop()
		if logs.Len() != 0 {
			t.Fatalf("cancelled sweep logged: %s", logs)
		}
	})
}
