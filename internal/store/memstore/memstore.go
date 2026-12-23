// Package memstore is an in-memory store.Store. It passes the same contract as
// the Postgres store and serves as a test double; it has no Notify or Listen.
package memstore

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"callcenter/internal/domain"
	"callcenter/internal/event"
	"callcenter/internal/store"
)

var _ store.Store = (*Store)(nil)

type record struct {
	ev        event.Event // ReceivedAt is always set
	processed bool
	attempts  int
	failed    bool
}

type key struct{ run, id string }

// Store is safe for concurrent use.
type Store struct {
	mu     sync.Mutex
	clock  func() time.Time
	events map[string]*record
	runs   map[string]domain.Run
	calls  map[key]domain.Call
	agents map[key]domain.Agent
}

// New returns an empty store.
func New() *Store {
	return &Store{
		clock:  time.Now,
		events: map[string]*record{},
		runs:   map[string]domain.Run{},
		calls:  map[key]domain.Call{},
		agents: map[key]domain.Agent{},
	}
}

func (s *Store) now() time.Time { return s.clock().UTC().Round(0) }

// InsertBatch implements store.EventLog.
func (s *Store) InsertBatch(_ context.Context, evs []event.Event) ([]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inserted := make([]bool, len(evs))
	for i, ev := range evs {
		if _, dup := s.events[ev.EventID]; dup {
			continue
		}
		if ev.ReceivedAt.IsZero() {
			ev.ReceivedAt = s.now()
		}
		s.events[ev.EventID] = &record{ev: ev}
		inserted[i] = true
	}
	return inserted, nil
}

// Project implements store.Store.
func (s *Store) Project(_ context.Context, ev event.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ev.ReceivedAt = s.now()
	rec := s.events[ev.EventID]
	if rec != nil {
		ev.ReceivedAt = rec.ev.ReceivedAt
		rec.processed = true
	}

	run := s.runs[ev.RunID]
	run.RunID = ev.RunID
	t := domain.Touched{Run: &run}
	call, agent := domain.Targets(ev)
	ck, ak := key{ev.RunID, ev.CallID}, key{ev.RunID, ev.AgentID}
	if call {
		c, ok := s.calls[ck]
		if !ok {
			c = domain.Call{RunID: ev.RunID, CallID: ev.CallID}
		}
		t.Call = &c
	}
	if agent {
		a, ok := s.agents[ak]
		if !ok {
			a = domain.Agent{RunID: ev.RunID, AgentID: ev.AgentID}
		}
		t.Agent = &a
	}

	domain.Apply(&t, ev)

	s.runs[ev.RunID] = run
	if call {
		s.calls[ck] = *t.Call
	}
	if agent {
		s.agents[ak] = *t.Agent
	}
	return nil
}

// MarkAttemptFailed implements store.Store.
func (s *Store) MarkAttemptFailed(_ context.Context, eventID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.events[eventID]
	if rec == nil {
		return false, store.ErrNotFound
	}
	rec.attempts++
	rec.failed = rec.attempts >= store.MaxAttempts
	return rec.failed, nil
}

// Unprocessed implements store.Store.
func (s *Store) Unprocessed(_ context.Context, olderThan time.Duration, limit int) ([]event.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.now().Add(-olderThan)
	out := []event.Event{}
	for _, rec := range s.events {
		if !rec.processed && !rec.failed && !rec.ev.ReceivedAt.After(cutoff) {
			out = append(out, rec.ev)
		}
	}
	slices.SortFunc(out, func(a, b event.Event) int {
		return cmp.Or(a.ReceivedAt.Compare(b.ReceivedAt), cmp.Compare(a.EventID, b.EventID))
	})
	return out[:min(limit, len(out))], nil
}

// RunState implements store.Store.
func (s *Store) RunState(_ context.Context, runID string) (domain.RunState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := domain.RunState{Run: s.runs[runID], Calls: []domain.Call{}, Agents: []domain.Agent{}}
	st.Run.RunID = runID
	for k, c := range s.calls {
		if k.run == runID {
			st.Calls = append(st.Calls, c)
		}
	}
	for k, a := range s.agents {
		if k.run == runID {
			st.Agents = append(st.Agents, a)
		}
	}
	slices.SortFunc(st.Calls, func(a, b domain.Call) int { return cmp.Compare(a.CallID, b.CallID) })
	slices.SortFunc(st.Agents, func(a, b domain.Agent) int { return cmp.Compare(a.AgentID, b.AgentID) })
	return st, nil
}

// ListRuns implements store.Store.
func (s *Store) ListRuns(_ context.Context, limit int) ([]domain.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []domain.Run{}
	for _, r := range s.runs {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b domain.Run) int {
		return cmp.Or(b.LastReceivedAt.Compare(a.LastReceivedAt), cmp.Compare(a.RunID, b.RunID))
	})
	return out[:min(limit, len(out))], nil
}

// Ping implements store.Store; the in-memory store is always reachable.
func (s *Store) Ping(context.Context) error { return nil }

// Pending implements store.Store.
func (s *Store) Pending(_ context.Context, runID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.events {
		if rec.ev.RunID == runID && !rec.processed && !rec.failed {
			return true, nil
		}
	}
	return false, nil
}
