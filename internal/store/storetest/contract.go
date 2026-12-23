// Package storetest is the behavioural contract every store.Store must pass.
package storetest

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"callcenter/internal/domain"
	"callcenter/internal/event"
	"callcenter/internal/store"
)

// t0 is in the past (received_at values must not lie in the future) and has
// whole-second precision so every store round-trips it exactly.
var t0 = time.Date(2025, 6, 1, 10, 0, 0, 0, time.UTC)

// RunContract runs every contract case against a fresh store from newStore.
func RunContract(t *testing.T, newStore func(t *testing.T) store.Store) {
	cases := []struct {
		name string
		fn   func(t *testing.T, s store.Store)
	}{
		{"InsertBatchReportsNewAndDuplicate", insertBatchReportsNewAndDuplicate},
		{"ProjectThenRunState", projectThenRunState},
		{"ProjectIsIdempotent", projectIsIdempotent},
		{"ProjectWithoutInsert", projectWithoutInsert},
		{"UnknownRunIsEmpty", unknownRunIsEmpty},
		{"RunStateSorted", runStateSorted},
		{"RunsIsolated", runsIsolated},
		{"UnprocessedOlderThan", unprocessedOlderThan},
		{"UnprocessedOldestFirstWithLimit", unprocessedOldestFirstWithLimit},
		{"MarkAttemptFailedAfterFive", markAttemptFailedAfterFive},
		{"MarkAttemptFailedUnknown", markAttemptFailedUnknown},
		{"ListRunsNewestFirst", listRunsNewestFirst},
		{"PendingUntilProjectedOrFailed", pendingUntilProjectedOrFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newStore(t)) })
	}
}

func insertBatchReportsNewAndDuplicate(t *testing.T, s store.Store) {
	e1 := queued(t, "e1", "r1", "c1", t0)
	e2 := queued(t, "e2", "r1", "c2", t0)
	e3 := queued(t, "e3", "r1", "c3", t0)
	equal(t, "first batch", insert(t, s, e1, e2), []bool{true, true})
	equal(t, "second batch", insert(t, s, e2, e3), []bool{false, true})
}

func projectThenRunState(t *testing.T, s store.Store) {
	evs := []event.Event{
		queued(t, "e1", "r1", "c1", t0),
		answered(t, "e2", "r1", "c1", "a1", t0.Add(5*time.Second)),
		ended(t, "e3", "r1", "c1", "completed", t0.Add(time.Minute)),
	}
	insert(t, s, evs...)
	project(t, s, evs...)

	st := runState(t, s, "r1")
	ans, end := t0.Add(5*time.Second), t0.Add(time.Minute)
	equal(t, "calls", st.Calls, []domain.Call{{
		RunID: "r1", CallID: "c1", QueuedAt: &t0, AnsweredAt: &ans, EndedAt: &end,
		EndReason: "completed", AgentID: "a1", From: "+15550001", Queue: "support",
	}})
	equal(t, "status", st.Calls[0].Status(), domain.StatusCompleted)
	equal(t, "agents", st.Agents, []domain.Agent{{RunID: "r1", AgentID: "a1"}})
	equal(t, "run id", st.Run.RunID, "r1")
	equal(t, "first event", st.Run.FirstEventAt, t0)
	equal(t, "last occurred", st.Run.LastOccurredAt, end)
	equal(t, "last received set", st.Run.LastReceivedAt.IsZero(), false)
	equal(t, "unprocessed", len(unprocessed(t, s, 0, 10)), 0)
}

func projectIsIdempotent(t *testing.T, s store.Store) {
	evs := []event.Event{
		queued(t, "e1", "r1", "c1", t0),
		status(t, "e2", "r1", "a1", "available", t0.Add(time.Second)),
	}
	insert(t, s, evs...)
	project(t, s, evs...)
	first := runState(t, s, "r1")
	project(t, s, evs...)
	equal(t, "state after re-projecting", runState(t, s, "r1"), first)
}

func projectWithoutInsert(t *testing.T, s store.Store) {
	project(t, s, queued(t, "e1", "r1", "c1", t0))
	st := runState(t, s, "r1")
	equal(t, "calls", len(st.Calls), 1)
	equal(t, "last received set", st.Run.LastReceivedAt.IsZero(), false)
}

func unknownRunIsEmpty(t *testing.T, s store.Store) {
	st := runState(t, s, "nope")
	equal(t, "run", st.Run, domain.Run{RunID: "nope"})
	// Empty results are non-nil empty slices in every store, so callers can
	// encode them as [] without a nil check.
	equal(t, "calls", st.Calls, []domain.Call{})
	equal(t, "agents", st.Agents, []domain.Agent{})
	runs, err := s.ListRuns(t.Context(), 10)
	noErr(t, err)
	equal(t, "runs", runs, []domain.Run{})
	equal(t, "unprocessed", unprocessed(t, s, 0, 10), []event.Event{})
}

func runStateSorted(t *testing.T, s store.Store) {
	evs := []event.Event{
		queued(t, "e1", "r1", "c2", t0),
		queued(t, "e2", "r1", "c1", t0),
		status(t, "e3", "r1", "a2", "available", t0),
		status(t, "e4", "r1", "a1", "break", t0),
	}
	insert(t, s, evs...)
	project(t, s, evs...)
	st := runState(t, s, "r1")
	equal(t, "call order", []string{st.Calls[0].CallID, st.Calls[1].CallID}, []string{"c1", "c2"})
	equal(t, "agent order", []string{st.Agents[0].AgentID, st.Agents[1].AgentID}, []string{"a1", "a2"})
}

func runsIsolated(t *testing.T, s store.Store) {
	evs := []event.Event{
		queued(t, "e1", "rA", "c1", t0),
		ended(t, "e2", "rB", "c1", "abandoned", t0.Add(time.Second)),
		status(t, "e3", "rA", "a1", "available", t0),
		status(t, "e4", "rB", "a1", "break", t0),
	}
	insert(t, s, evs...)
	project(t, s, evs...)

	a, b := runState(t, s, "rA"), runState(t, s, "rB")
	endB := t0.Add(time.Second)
	equal(t, "run A calls", a.Calls, []domain.Call{{RunID: "rA", CallID: "c1", QueuedAt: &t0, From: "+15550001", Queue: "support"}})
	equal(t, "run B calls", b.Calls, []domain.Call{{RunID: "rB", CallID: "c1", EndedAt: &endB, EndReason: "abandoned"}})
	equal(t, "run A agents", a.Agents, []domain.Agent{{RunID: "rA", AgentID: "a1", Name: "Ada", Status: "available", StatusAt: &t0, StatusEventID: "e3"}})
	equal(t, "run B agents", b.Agents, []domain.Agent{{RunID: "rB", AgentID: "a1", Name: "Ada", Status: "break", StatusAt: &t0, StatusEventID: "e4"}})
}

func unprocessedOlderThan(t *testing.T, s store.Store) {
	e := ended(t, "e1", "r1", "c1", "completed", t0)
	insert(t, s, e)
	equal(t, "older than an hour", len(unprocessed(t, s, time.Hour, 10)), 0)

	got := unprocessed(t, s, 0, 10)
	equal(t, "count", len(got), 1)
	equal(t, "received set", got[0].ReceivedAt.IsZero(), false)
	// The event is rebuilt from the stored body, which a store may re-encode.
	got[0].Raw, got[0].ReceivedAt, e.Raw = nil, time.Time{}, nil
	equal(t, "event", got[0], e)
}

func unprocessedOldestFirstWithLimit(t *testing.T, s store.Store) {
	newer := queued(t, "e1", "r1", "c1", t0)
	newer.ReceivedAt = t0.Add(time.Second)
	older := queued(t, "e2", "r1", "c2", t0)
	older.ReceivedAt = t0
	insert(t, s, newer, older)

	equal(t, "limited", ids(unprocessed(t, s, 0, 1)), []string{"e2"})
	all := unprocessed(t, s, 0, 10)
	equal(t, "oldest first", ids(all), []string{"e2", "e1"})
	equal(t, "received_at kept", all[0].ReceivedAt, t0)
}

func markAttemptFailedAfterFive(t *testing.T, s store.Store) {
	insert(t, s, queued(t, "e1", "r1", "c1", t0))
	for i := 1; i < store.MaxAttempts; i++ {
		failed, err := s.MarkAttemptFailed(t.Context(), "e1")
		noErr(t, err)
		equal(t, "failed before the last attempt", failed, false)
	}
	failed, err := s.MarkAttemptFailed(t.Context(), "e1")
	noErr(t, err)
	equal(t, "failed at the last attempt", failed, true)
	equal(t, "unprocessed", len(unprocessed(t, s, 0, 10)), 0)
}

func markAttemptFailedUnknown(t *testing.T, s store.Store) {
	_, err := s.MarkAttemptFailed(t.Context(), "nope")
	equal(t, "ErrNotFound", errors.Is(err, store.ErrNotFound), true)
}

func listRunsNewestFirst(t *testing.T, s store.Store) {
	for i, run := range []string{"rA", "rC", "rB"} {
		e := queued(t, "e"+run, run, "c1", t0)
		e.ReceivedAt = t0.Add(time.Duration(i) * time.Second)
		insert(t, s, e)
		project(t, s, e)
	}
	runs, err := s.ListRuns(t.Context(), 10)
	noErr(t, err)
	equal(t, "order", runIDs(runs), []string{"rB", "rC", "rA"})
	equal(t, "newest received", runs[0].LastReceivedAt, t0.Add(2*time.Second))

	runs, err = s.ListRuns(t.Context(), 2)
	noErr(t, err)
	equal(t, "limited", runIDs(runs), []string{"rB", "rC"})
}

func pendingUntilProjectedOrFailed(t *testing.T, s store.Store) {
	equal(t, "unknown run", pending(t, s, "r1"), false)
	e1, e2 := queued(t, "e1", "r1", "c1", t0), queued(t, "e2", "r1", "c2", t0)
	insert(t, s, e1, e2, queued(t, "e3", "rOther", "c1", t0))
	equal(t, "inserted, unprojected", pending(t, s, "r1"), true)
	project(t, s, e1)
	equal(t, "one still unprojected", pending(t, s, "r1"), true)
	for range store.MaxAttempts {
		_, err := s.MarkAttemptFailed(t.Context(), "e2")
		noErr(t, err)
	}
	equal(t, "projected or failed", pending(t, s, "r1"), false)
	equal(t, "other run unaffected", pending(t, s, "rOther"), true)
}

// --- event builders ---

func queued(t fataler, id, run, call string, at time.Time) event.Event {
	return decode(t, id, run, event.CallQueued, at, map[string]any{
		"call_id": call, "data": map[string]string{"from": "+15550001", "queue": "support"},
	})
}

func answered(t fataler, id, run, call, agent string, at time.Time) event.Event {
	return decode(t, id, run, event.CallAnswered, at, map[string]any{"call_id": call, "agent_id": agent})
}

func ended(t fataler, id, run, call, reason string, at time.Time) event.Event {
	return decode(t, id, run, event.CallEnded, at, map[string]any{
		"call_id": call, "data": map[string]string{"reason": reason},
	})
}

func status(t fataler, id, run, agent, st string, at time.Time) event.Event {
	return decode(t, id, run, event.AgentStatusChanged, at, map[string]any{
		"agent_id": agent, "data": map[string]string{"status": st, "name": "Ada"},
	})
}

func decode(t fataler, id, run string, typ event.Type, at time.Time, body map[string]any) event.Event {
	t.Helper()
	body["event_id"], body["run_id"], body["type"], body["occurred_at"] = id, run, typ, at.Format(time.RFC3339Nano)
	raw, _ := json.Marshal(body) // a map of strings always marshals
	ev, err := event.Decode(raw)
	noErr(t, err)
	return ev
}

// --- store helpers ---

func insert(t *testing.T, s store.Store, evs ...event.Event) []bool {
	t.Helper()
	inserted, err := s.InsertBatch(t.Context(), evs)
	noErr(t, err)
	return inserted
}

func project(t *testing.T, s store.Store, evs ...event.Event) {
	t.Helper()
	for _, ev := range evs {
		noErr(t, s.Project(t.Context(), ev))
	}
}

func runState(t *testing.T, s store.Store, runID string) domain.RunState {
	t.Helper()
	st, err := s.RunState(t.Context(), runID)
	noErr(t, err)
	return st
}

func unprocessed(t *testing.T, s store.Store, olderThan time.Duration, limit int) []event.Event {
	t.Helper()
	evs, err := s.Unprocessed(t.Context(), olderThan, limit)
	noErr(t, err)
	return evs
}

func pending(t *testing.T, s store.Store, runID string) bool {
	t.Helper()
	p, err := s.Pending(t.Context(), runID)
	noErr(t, err)
	return p
}

func ids(evs []event.Event) []string {
	out := []string{}
	for _, ev := range evs {
		out = append(out, ev.EventID)
	}
	return out
}

func runIDs(runs []domain.Run) []string {
	out := []string{}
	for _, r := range runs {
		out = append(out, r.RunID)
	}
	return out
}

// --- assertions ---

// fataler is the part of testing.TB the assertions use, so they can be tested.
type fataler interface {
	Helper()
	Fatalf(format string, args ...any)
}

func noErr(t fataler, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func equal(t fataler, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %+v, want %+v", what, got, want)
	}
}
