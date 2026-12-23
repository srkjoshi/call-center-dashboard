package projection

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
	"callcenter/internal/store"
	"callcenter/internal/store/memstore"
)

type fakeNotifier struct {
	mu   sync.Mutex
	runs []string
	err  error
}

func (n *fakeNotifier) Notify(_ context.Context, runID string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.runs = append(n.runs, runID)
	return n.err
}

// failingStore wraps a memstore; Project always fails and MarkAttemptFailed calls are counted.
type failingStore struct {
	*memstore.Store
	projectErr error
	marks      int
}

func (f *failingStore) Project(ctx context.Context, _ event.Event) error {
	if f.projectErr != nil {
		return f.projectErr
	}
	return ctx.Err()
}

func (f *failingStore) MarkAttemptFailed(ctx context.Context, id string) (bool, error) {
	f.marks++
	return f.Store.MarkAttemptFailed(ctx, id)
}

func lagCount(t *testing.T, m *obs.Metrics) (uint64, float64) {
	t.Helper()
	mfs, err := m.Reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "projection_lag_seconds" {
			h := mf.GetMetric()[0].GetHistogram()
			return h.GetSampleCount(), h.GetSampleSum()
		}
	}
	t.Fatal("projection_lag_seconds not registered")
	return 0, 0
}

func newLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return obs.NewLogger(&buf, slog.LevelDebug), &buf
}

func queued(id string) event.Event {
	return event.Event{
		EventID: id, RunID: "run-1", Type: event.CallQueued, CallID: "c1",
		OccurredAt: time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC),
	}
}

func TestProjector_SuccessNotifies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		ms := memstore.New()
		e := queued("e1")
		if _, err := ms.InsertBatch(ctx, []event.Event{e}); err != nil {
			t.Fatal(err)
		}
		n := &fakeNotifier{}
		m := obs.NewMetrics()
		l, logs := newLogger()
		p := NewProjector(ms, n, m, l)

		e.ReceivedAt = time.Now().Add(-300 * time.Millisecond)
		p.Process(ctx, e)

		rs, err := ms.RunState(ctx, "run-1")
		if err != nil {
			t.Fatal(err)
		}
		if len(rs.Calls) != 1 || rs.Calls[0].CallID != "c1" {
			t.Fatalf("RunState not projected: %+v", rs)
		}
		if len(n.runs) != 1 || n.runs[0] != "run-1" {
			t.Fatalf("Notify calls = %v, want [run-1]", n.runs)
		}
		if cnt, sum := lagCount(t, m); cnt != 1 || sum != 0.3 {
			t.Fatalf("lag count=%d sum=%v, want 1 and 0.3", cnt, sum)
		}
		left, _ := ms.Unprocessed(ctx, 0, 10)
		if len(left) != 0 {
			t.Fatalf("event still unprocessed: %v", left)
		}
		if logs.Len() != 0 {
			t.Fatalf("unexpected logs: %s", logs)
		}
	})
}

func TestProjector_NoLagWithoutReceivedAt(t *testing.T) {
	m := obs.NewMetrics()
	l, _ := newLogger()
	p := NewProjector(memstore.New(), &fakeNotifier{}, m, l)
	p.Process(t.Context(), queued("e1")) // ReceivedAt is zero
	if cnt, _ := lagCount(t, m); cnt != 0 {
		t.Fatalf("lag observed %d times for a zero ReceivedAt", cnt)
	}
}

func TestProjector_NotifyErrorLogged(t *testing.T) {
	n := &fakeNotifier{err: errors.New("pg down")}
	m := obs.NewMetrics()
	l, logs := newLogger()
	ms := memstore.New()
	p := NewProjector(ms, n, m, l)
	p.Process(t.Context(), queued("e1"))

	rs, _ := ms.RunState(t.Context(), "run-1")
	if len(rs.Calls) != 1 {
		t.Fatal("projection lost after notify error")
	}
	out := logs.String()
	if !strings.Contains(out, `"level":"WARN"`) || !strings.Contains(out, "pg down") || !strings.Contains(out, `"run_id":"run-1"`) {
		t.Fatalf("notify error not logged at WARN: %s", out)
	}
	if got := testutil.ToFloat64(m.ProjectorErrors); got != 0 {
		t.Fatalf("ProjectorErrors = %v, want 0", got)
	}
}

func TestProjector_ErrorMarksAttempt(t *testing.T) {
	ctx := t.Context()
	fs := &failingStore{Store: memstore.New(), projectErr: errors.New("deadlock")}
	e := queued("e1")
	if _, err := fs.InsertBatch(ctx, []event.Event{e}); err != nil {
		t.Fatal(err)
	}
	n := &fakeNotifier{}
	m := obs.NewMetrics()
	l, logs := newLogger()
	p := NewProjector(fs, n, m, l)

	for i := 1; i < store.MaxAttempts; i++ {
		p.Process(ctx, e)
	}
	if got := testutil.ToFloat64(m.EventsFailed); got != 0 {
		t.Fatalf("EventsFailed = %v before MaxAttempts", got)
	}
	if strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("ERROR logged before MaxAttempts: %s", logs)
	}
	p.Process(ctx, e)

	if fs.marks != store.MaxAttempts {
		t.Fatalf("MarkAttemptFailed called %d times, want %d", fs.marks, store.MaxAttempts)
	}
	if got := testutil.ToFloat64(m.ProjectorErrors); got != store.MaxAttempts {
		t.Fatalf("ProjectorErrors = %v, want %d", got, store.MaxAttempts)
	}
	if got := testutil.ToFloat64(m.EventsFailed); got != 1 {
		t.Fatalf("EventsFailed = %v, want 1", got)
	}
	if len(n.runs) != 0 {
		t.Fatalf("Notify called on failure: %v", n.runs)
	}
	out := logs.String()
	for _, want := range []string{`"level":"WARN"`, "deadlock", `"event_id":"e1"`, `"level":"ERROR"`, `"run_id":"run-1"`, `"type":"call.queued"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("logs missing %s: %s", want, out)
		}
	}
	if left, _ := fs.Unprocessed(ctx, 0, 10); len(left) != 0 {
		t.Fatalf("failed event still listed as unprocessed: %v", left)
	}
}

func TestProjector_MarkAttemptError(t *testing.T) {
	fs := &failingStore{Store: memstore.New(), projectErr: errors.New("boom")}
	m := obs.NewMetrics()
	l, logs := newLogger()
	p := NewProjector(fs, &fakeNotifier{}, m, l)
	p.Process(t.Context(), queued("missing")) // not in the store: MarkAttemptFailed → ErrNotFound

	if !strings.Contains(logs.String(), store.ErrNotFound.Error()) {
		t.Fatalf("MarkAttemptFailed error not logged: %s", logs)
	}
	if got := testutil.ToFloat64(m.EventsFailed); got != 0 {
		t.Fatalf("EventsFailed = %v, want 0", got)
	}
}

func TestProjector_ShutdownSkipsMark(t *testing.T) {
	fs := &failingStore{Store: memstore.New()} // Project returns ctx.Err()
	m := obs.NewMetrics()
	l, logs := newLogger()
	p := NewProjector(fs, &fakeNotifier{}, m, l)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p.Process(ctx, queued("e1"))

	if fs.marks != 0 {
		t.Fatalf("MarkAttemptFailed called %d times on shutdown", fs.marks)
	}
	if got := testutil.ToFloat64(m.ProjectorErrors); got != 0 {
		t.Fatalf("ProjectorErrors = %v on shutdown", got)
	}
	if logs.Len() != 0 {
		t.Fatalf("unexpected logs on shutdown: %s", logs)
	}
}
