package live

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"callcenter/internal/obs"
	"callcenter/internal/store"
)

// fakeLoader returns a snapshot whose Stats.TotalCalls is the current version
// for the requested run; it counts calls per run.
type fakeLoader struct {
	mu      sync.Mutex
	version map[string]int
	calls   map[string]int
	err     error
}

func newFakeLoader() *fakeLoader {
	return &fakeLoader{version: map[string]int{}, calls: map[string]int{}}
}

func (f *fakeLoader) set(run string, v int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version[run] = v
}

func (f *fakeLoader) count(run string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[run]
}

func (f *fakeLoader) load(_ context.Context, run string) (Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[run]++
	if f.err != nil {
		return Snapshot{}, f.err
	}
	s := BuildSnapshot(emptyState(run), t0)
	s.Stats.TotalCalls = f.version[run]
	return s, nil
}

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type hubHarness struct {
	hub  *Hub
	load *fakeLoader
	m    *obs.Metrics
	logs *logBuf
}

func newHubHarness(t *testing.T, coalesce time.Duration) *hubHarness {
	t.Helper()
	h := &hubHarness{load: newFakeLoader(), m: obs.NewMetrics(), logs: &logBuf{}}
	h.hub = NewHub(h.load.load, coalesce, h.m, slog.New(slog.NewJSONHandler(h.logs, nil)))
	return h
}

func (h *hubHarness) run(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { h.hub.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	synctest.Wait()
}

func recvNow(t *testing.T, ch <-chan Snapshot) (Snapshot, bool) {
	t.Helper()
	select {
	case s := <-ch:
		return s, true
	default:
		return Snapshot{}, false
	}
}

func TestHub_CoalescesNotifications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 100*time.Millisecond)
		h.run(t)
		ch, cancel := h.hub.Subscribe("r")
		defer cancel()

		for i := 1; i <= 50; i++ {
			h.load.set("r", i)
			h.hub.Notify("r")
			time.Sleep(200 * time.Microsecond)
		}
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()

		if n := h.load.count("r"); n < 1 || n > 2 {
			t.Fatalf("loader calls = %d, want 1..2", n)
		}
		s, ok := recvNow(t, ch)
		if !ok || s.Stats.TotalCalls != 50 || s.RunID != "r" {
			t.Fatalf("received %+v (ok=%v), want the final snapshot (version 50)", s, ok)
		}
	})
}

func TestHub_NotifyDuringLoadSchedulesAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 100*time.Millisecond)
		h.run(t)
		ch, cancel := h.hub.Subscribe("r")
		defer cancel()

		h.hub.Notify("r")
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		h.load.set("r", 7)
		h.hub.Notify("r")
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		if n := h.load.count("r"); n != 2 {
			t.Fatalf("loader calls = %d, want 2", n)
		}
		if s, ok := recvNow(t, ch); !ok || s.Stats.TotalCalls != 7 {
			t.Fatalf("received %+v (ok=%v), want version 7", s, ok)
		}
	})
}

func TestHub_OnlyMatchingRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.run(t)
		a, cancelA := h.hub.Subscribe("a")
		defer cancelA()
		b, cancelB := h.hub.Subscribe("b")
		defer cancelB()

		h.hub.Notify("a")
		h.hub.Notify("nobody-listens")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		if s, ok := recvNow(t, a); !ok || s.RunID != "a" {
			t.Fatalf("run a got %+v (ok=%v)", s, ok)
		}
		if s, ok := recvNow(t, b); ok {
			t.Fatalf("run b got %+v, want nothing", s)
		}
		if n := h.load.count("nobody-listens"); n != 0 {
			t.Fatalf("loaded a run with no subscribers %d times", n)
		}
	})
}

func TestHub_NotifyEmptyRefreshesAllSubscribedRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.run(t)
		a, cancelA := h.hub.Subscribe("a")
		defer cancelA()
		b, cancelB := h.hub.Subscribe("b")
		defer cancelB()
		gone, cancelGone := h.hub.Subscribe("gone")
		cancelGone()
		_ = gone
		h.load.set("a", 1)
		h.load.set("b", 2)

		h.hub.Notify("")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		if s, ok := recvNow(t, a); !ok || s.Stats.TotalCalls != 1 {
			t.Fatalf("run a got %+v (ok=%v)", s, ok)
		}
		if s, ok := recvNow(t, b); !ok || s.Stats.TotalCalls != 2 {
			t.Fatalf("run b got %+v (ok=%v)", s, ok)
		}
		if n := h.load.count("gone") + h.load.count(""); n != 0 {
			t.Fatalf("loaded unsubscribed/empty runs %d times", n)
		}
	})
}

func TestHub_SlowSubscriberGetsLatest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.run(t)
		slow, cancelSlow := h.hub.Subscribe("r")
		defer cancelSlow()
		fast, cancelFast := h.hub.Subscribe("r")
		defer cancelFast()

		var fastSeen []int
		for i := 1; i <= 3; i++ {
			h.load.set("r", i)
			h.hub.Notify("r") // never blocks even though slow never reads
			time.Sleep(20 * time.Millisecond)
			synctest.Wait()
			s, _ := recvNow(t, fast)
			fastSeen = append(fastSeen, s.Stats.TotalCalls)
		}
		if fastSeen[0] != 1 || fastSeen[1] != 2 || fastSeen[2] != 3 {
			t.Fatalf("fast subscriber saw %v, want [1 2 3]", fastSeen)
		}
		if s, ok := recvNow(t, slow); !ok || s.Stats.TotalCalls != 3 {
			t.Fatalf("slow subscriber got %+v (ok=%v), want latest (3)", s, ok)
		}
		if _, ok := recvNow(t, slow); ok {
			t.Fatal("slow subscriber has a second buffered snapshot, want buffer 1")
		}
	})
}

func TestHub_CancelUnsubscribes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.run(t)
		ch1, cancel1 := h.hub.Subscribe("r")
		_, cancel2 := h.hub.Subscribe("r")
		if g := testutil.ToFloat64(h.m.SSEClients); g != 2 {
			t.Fatalf("SSEClients = %v, want 2", g)
		}
		cancel1()
		cancel1() // idempotent
		if g := testutil.ToFloat64(h.m.SSEClients); g != 1 {
			t.Fatalf("SSEClients = %v, want 1", g)
		}
		h.hub.Notify("r")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if _, ok := recvNow(t, ch1); ok {
			t.Fatal("cancelled subscriber received a snapshot")
		}
		cancel2()
		if g := testutil.ToFloat64(h.m.SSEClients); g != 0 {
			t.Fatalf("SSEClients = %v, want 0", g)
		}
		h.hub.Notify("r")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if n := h.load.count("r"); n != 1 {
			t.Fatalf("loader calls = %d, want 1 (none after the last cancel)", n)
		}
	})
}

func TestHub_UnsubscribeBeforeTimerFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 100*time.Millisecond)
		h.run(t)
		_, cancel := h.hub.Subscribe("r")
		h.hub.Notify("r")
		cancel()
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		if n := h.load.count("r"); n != 0 {
			t.Fatalf("loader calls = %d, want 0", n)
		}
	})
}

func TestHub_LoaderErrorLoggedNoSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.load.err = errors.New("db down")
		h.run(t)
		ch, cancel := h.hub.Subscribe("r")
		defer cancel()
		h.hub.Notify("r")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if _, ok := recvNow(t, ch); ok {
			t.Fatal("subscriber received a snapshot after a loader error")
		}
		if logs := h.logs.String(); !strings.Contains(logs, "db down") || !strings.Contains(logs, `"run_id":"r"`) {
			t.Fatalf("logs = %s, want the error with run_id", logs)
		}
	})
}

func TestHub_NotifyBeforeRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		ch, cancel := h.hub.Subscribe("r")
		defer cancel()
		h.hub.Notify("r")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if n := h.load.count("r"); n != 0 {
			t.Fatalf("loaded before Run: %d", n)
		}
		h.run(t)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if _, ok := recvNow(t, ch); !ok {
			t.Fatal("notification queued before Run was not delivered")
		}
	})
}

func TestHub_NotifyCtxIsANotifier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 10*time.Millisecond)
		h.run(t)
		ch, cancel := h.hub.Subscribe("r")
		defer cancel()
		if err := store.NotifierFunc(h.hub.NotifyCtx).Notify(t.Context(), "r"); err != nil {
			t.Fatalf("NotifyCtx = %v", err)
		}
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if _, ok := recvNow(t, ch); !ok {
			t.Fatal("NotifyCtx did not deliver a snapshot")
		}
	})
}

func TestHub_StopsAfterRunCtxDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHubHarness(t, 100*time.Millisecond)
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { h.hub.Run(ctx); close(done) }()
		synctest.Wait()
		ch, cancel := h.hub.Subscribe("r")
		defer cancel()

		h.hub.Notify("r") // timer pending when Run stops
		stop()
		<-done
		h.hub.Notify("r") // after Run returned
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		if n := h.load.count("r"); n != 0 {
			t.Fatalf("loader calls after stop = %d, want 0", n)
		}
		if _, ok := recvNow(t, ch); ok {
			t.Fatal("snapshot delivered after stop")
		}
	})
}

// A loader that stalls across several coalesce windows never has a second
// load of the same run running beside it; one follow-up load runs after it.
func TestHub_OneLoadInFlightPerRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls, active, maxActive atomic.Int32
		var version atomic.Int32
		hub := NewHub(func(ctx context.Context, run string) (Snapshot, error) {
			n := calls.Add(1)
			a := active.Add(1)
			defer active.Add(-1)
			if a > maxActive.Load() {
				maxActive.Store(a)
			}
			if n == 1 {
				<-release
			}
			s := BuildSnapshot(emptyState(run), t0)
			s.Stats.TotalCalls = int(version.Load())
			return s, nil
		}, 10*time.Millisecond, obs.NewMetrics(), slog.New(slog.DiscardHandler))
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { hub.Run(ctx); close(done) }()
		defer func() { stop(); <-done }()
		ch, cancel := hub.Subscribe("r")
		defer cancel()

		hub.Notify("r")
		time.Sleep(15 * time.Millisecond)
		synctest.Wait()           // load 1 is blocked
		for i := 1; i <= 5; i++ { // 5 coalesce windows of notifications
			version.Store(int32(i))
			hub.Notify("r")
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("loads started while one was in flight: %d, want 1", n)
		}
		close(release)
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if n := calls.Load(); n != 2 {
			t.Fatalf("loads = %d, want exactly one follow-up", n)
		}
		if m := maxActive.Load(); m != 1 {
			t.Fatalf("max concurrent loads = %d, want 1", m)
		}
		if s, ok := recvNow(t, ch); !ok || s.Stats.TotalCalls != 5 {
			t.Fatalf("got %+v (ok=%v), want the latest state (5)", s, ok)
		}
	})
}

func TestHub_LoadTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logBuf{}
		hub := NewHub(func(ctx context.Context, _ string) (Snapshot, error) {
			<-ctx.Done() // a stalled store
			return Snapshot{}, ctx.Err()
		}, 10*time.Millisecond, obs.NewMetrics(), slog.New(slog.NewJSONHandler(logs, nil)))
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { hub.Run(ctx); close(done) }()
		defer func() { stop(); <-done }()
		ch, cancel := hub.Subscribe("r")
		defer cancel()

		start := time.Now()
		hub.Notify("r")
		time.Sleep(10*time.Millisecond + loadTimeout)
		synctest.Wait()
		if !strings.Contains(logs.String(), "deadline exceeded") {
			t.Fatalf("after %v logs = %s, want a load timeout", time.Since(start), logs.String())
		}
		if _, ok := recvNow(t, ch); ok {
			t.Fatal("snapshot delivered after a timed-out load")
		}
	})
}

func TestHub_UnsubscribeDuringLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int32
		hub := NewHub(func(ctx context.Context, run string) (Snapshot, error) {
			calls.Add(1)
			<-release
			return BuildSnapshot(emptyState(run), t0), nil
		}, 10*time.Millisecond, obs.NewMetrics(), slog.New(slog.DiscardHandler))
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { hub.Run(ctx); close(done) }()
		defer func() { stop(); <-done }()
		ch, cancel := hub.Subscribe("r")

		hub.Notify("r")
		time.Sleep(15 * time.Millisecond)
		synctest.Wait() // load is blocked
		cancel()
		close(release)
		synctest.Wait()
		if n := calls.Load(); n != 1 {
			t.Fatalf("loads = %d, want 1", n)
		}
		if _, ok := recvNow(t, ch); ok {
			t.Fatal("snapshot delivered to a subscriber that left during the load")
		}
	})
}
