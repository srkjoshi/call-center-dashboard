// Package ingest turns accepted webhooks into durably committed events.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"callcenter/internal/event"
	"callcenter/internal/obs"
	"callcenter/internal/store"
)

// Result is the outcome of a committed Submit.
type Result int

const (
	Accepted  Result = iota // the event was new and is now in the log
	Duplicate               // the event was already in the log (or earlier in its batch)
)

var (
	ErrOverloaded  = errors.New("ingest queue full")
	ErrUnavailable = errors.New("event log unavailable")
)

// commitTimeout bounds one InsertBatch call. It is independent of any
// request's context, because every waiter in the batch depends on the commit.
const commitTimeout = 5 * time.Second

// BatcherOptions tunes group commit.
type BatcherOptions struct {
	MaxBatch  int           // most events per InsertBatch call
	MaxWait   time.Duration // longest a batch waits for more events after its first
	QueueSize int           // queued events beyond which Submit returns ErrOverloaded
}

type result struct {
	res Result
	err error
}

type request struct {
	ev    event.Event
	reply chan result // buffered 1: the writer never blocks on a waiter that gave up
}

// Batcher group-commits submitted events: one writer goroutine (Run) gathers
// queued events into batches and stores each batch with one InsertBatch call.
type Batcher struct {
	log         store.EventLog
	o           BatcherOptions
	m           *obs.Metrics
	l           *slog.Logger
	onCommitted func([]event.Event)
	queue       chan request

	mu     sync.RWMutex
	closed bool // set by Run on shutdown; guarded by mu so no Submit enqueues after the final drain
}

// NewBatcher returns a Batcher that writes to log. After each successful
// commit, onCommitted (if non-nil) is called from the writer goroutine with
// the newly inserted events in submit order. It must not block: the writer
// commits nothing else until it returns.
func NewBatcher(log store.EventLog, o BatcherOptions, m *obs.Metrics, l *slog.Logger, onCommitted func([]event.Event)) *Batcher {
	return &Batcher{log: log, o: o, m: m, l: l, onCommitted: onCommitted, queue: make(chan request, o.QueueSize)}
}

// Submit stamps ev.ReceivedAt, enqueues ev and waits until its batch has been
// committed. It returns ErrOverloaded at once if the queue is full,
// ErrUnavailable if the commit failed or the Batcher has shut down, and
// ctx.Err() if ctx ends first (the event may still be committed).
// The Result is meaningless when err != nil.
func (b *Batcher) Submit(ctx context.Context, ev event.Event) (Result, error) {
	ev.ReceivedAt = time.Now().UTC()
	req := request{ev: ev, reply: make(chan result, 1)}

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return 0, ErrUnavailable
	}
	select {
	case b.queue <- req:
		b.m.QueueDepth.Set(float64(len(b.queue)))
		b.mu.RUnlock()
	default:
		b.mu.RUnlock()
		return 0, ErrOverloaded
	}

	select {
	case r := <-req.reply:
		return r.res, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Run is the writer loop. It returns once ctx is done and every event queued
// before then has been committed; later Submits return ErrUnavailable.
func (b *Batcher) Run(ctx context.Context) {
	for ctx.Err() == nil { // checked first so shutdown never races a ready queue
		select {
		case req := <-b.queue:
			b.commit(b.gather(ctx, req))
		case <-ctx.Done():
		}
	}
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.flush()
}

// gather collects up to MaxBatch requests, starting with first, until MaxWait
// passes or ctx ends.
func (b *Batcher) gather(ctx context.Context, first request) []request {
	batch := []request{first}
	timer := time.NewTimer(b.o.MaxWait)
	defer timer.Stop()
	for len(batch) < b.o.MaxBatch {
		select {
		case req := <-b.queue:
			batch = append(batch, req)
		case <-timer.C:
			return batch
		case <-ctx.Done():
			return batch
		}
	}
	return batch
}

// flush commits everything left in the queue, MaxBatch at a time.
func (b *Batcher) flush() {
	for {
		var batch []request
	fill:
		for len(batch) < b.o.MaxBatch {
			select {
			case req := <-b.queue:
				batch = append(batch, req)
			default:
				break fill
			}
		}
		if len(batch) == 0 {
			return
		}
		b.commit(batch)
	}
}

// commit stores the batch's distinct events in one InsertBatch call and
// replies to every waiter. The first request for an EventID gets the store's
// answer; later ones in the same batch are Duplicate.
func (b *Batcher) commit(batch []request) {
	b.m.QueueDepth.Set(float64(len(b.queue)))

	evs := make([]event.Event, 0, len(batch))
	slot := make([]int, len(batch)) // index into evs, or -1 for an in-batch duplicate
	index := make(map[string]int, len(batch))
	for i, req := range batch {
		if _, dup := index[req.ev.EventID]; dup {
			slot[i] = -1
			continue
		}
		index[req.ev.EventID] = len(evs)
		slot[i] = len(evs)
		evs = append(evs, req.ev)
	}

	ctx, cancel := context.WithTimeout(context.Background(), commitTimeout)
	start := time.Now()
	inserted, err := b.log.InsertBatch(ctx, evs)
	cancel()
	b.m.BatchCommit.Observe(time.Since(start).Seconds())
	b.m.BatchSize.Observe(float64(len(evs)))

	if err != nil {
		b.l.Error("ingest batch commit failed", "batch_size", len(evs), "err", err)
		err = fmt.Errorf("%w: %w", ErrUnavailable, err)
		for _, req := range batch {
			req.reply <- result{err: err}
		}
		return
	}

	for i, req := range batch {
		r := Duplicate
		if s := slot[i]; s >= 0 && inserted[s] {
			r = Accepted
		}
		req.reply <- result{res: r}
	}

	if b.onCommitted == nil {
		return
	}
	var fresh []event.Event
	for i, ev := range evs {
		if inserted[i] {
			fresh = append(fresh, ev)
		}
	}
	if len(fresh) > 0 {
		b.onCommitted(fresh)
	}
}
