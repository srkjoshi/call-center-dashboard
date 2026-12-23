package projection

import (
	"context"
	"errors"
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
		r := NewRouter(2, 10, proc)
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
		sw := NewSweeper(es, NewRouter(1, 1, &recorder{}), time.Second, 2*time.Second, 500, l)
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
