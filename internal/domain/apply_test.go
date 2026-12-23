package domain

import (
	"testing"
	"time"

	"callcenter/internal/event"
)

var t0 = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

func at(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

func callEv(typ event.Type, sec int, agent string) event.Event {
	return event.Event{EventID: string(typ) + agent, RunID: "r1", Type: typ, OccurredAt: at(sec), CallID: "c1", AgentID: agent}
}

func agentEv(id string, sec int, status, name string) event.Event {
	return event.Event{EventID: id, RunID: "r1", Type: event.AgentStatusChanged, OccurredAt: at(sec),
		AgentID: "a1", Data: event.Data{Status: status, Name: name}}
}

// applyAll folds events into one call and one agent row, as a store would.
func applyAll(evs ...event.Event) (Run, Call, Agent) {
	var r Run
	c := Call{RunID: "r1", CallID: "c1"}
	a := Agent{RunID: "r1", AgentID: "a1"}
	for _, ev := range evs {
		t := &Touched{Run: &r}
		wantCall, wantAgent := Targets(ev)
		if wantCall {
			t.Call = &c
		}
		if wantAgent {
			t.Agent = &a
		}
		Apply(t, ev)
	}
	return r, c, a
}

func TestTargets(t *testing.T) {
	cases := []struct {
		ev          event.Event
		call, agent bool
	}{
		{event.Event{Type: event.CallQueued}, true, false},
		{event.Event{Type: event.CallAnswered, AgentID: "a1"}, true, true},
		{event.Event{Type: event.CallEnded}, true, false},
		{event.Event{Type: event.AgentStatusChanged, AgentID: "a1"}, false, true},
	}
	for _, tc := range cases {
		c, a := Targets(tc.ev)
		if c != tc.call || a != tc.agent {
			t.Errorf("Targets(%s) = %v,%v want %v,%v", tc.ev.Type, c, a, tc.call, tc.agent)
		}
	}
}

func TestApply_QueuedKeepsEarliest(t *testing.T) {
	q2 := callEv(event.CallQueued, 2, "")
	q2.Data = event.Data{From: "+1", Queue: "sales"}
	q1 := callEv(event.CallQueued, 1, "")
	q1.Data = event.Data{From: "+2", Queue: "support"}
	_, c, _ := applyAll(q2, q1)
	if !c.QueuedAt.Equal(at(1)) {
		t.Fatalf("QueuedAt = %v, want %v", c.QueuedAt, at(1))
	}
	if c.From != "+2" || c.Queue != "support" {
		t.Fatalf("From/Queue = %q/%q, want values from the earliest queued", c.From, c.Queue)
	}
	_, c, _ = applyAll(q1, q2)
	if c.From != "+2" || c.Queue != "support" {
		t.Fatalf("in order: From/Queue = %q/%q, want values from the earliest queued", c.From, c.Queue)
	}
}

func TestApply_RingingKeepsEarliest(t *testing.T) {
	_, c, _ := applyAll(callEv(event.CallRinging, 2, "a1"), callEv(event.CallRinging, 1, "a1"))
	if !c.RingingAt.Equal(at(1)) {
		t.Fatalf("RingingAt = %v", c.RingingAt)
	}
}

func TestApply_AnsweredKeepsEarliest(t *testing.T) {
	_, c, _ := applyAll(callEv(event.CallAnswered, 2, "a1"), callEv(event.CallAnswered, 1, "a1"))
	if !c.AnsweredAt.Equal(at(1)) {
		t.Fatalf("AnsweredAt = %v", c.AnsweredAt)
	}
}

func endEv(sec int, reason string) event.Event {
	ev := callEv(event.CallEnded, sec, "")
	ev.EventID += reason
	ev.Data.Reason = reason
	return ev
}

func TestApply_EndedKeepsEarliest(t *testing.T) {
	_, c, _ := applyAll(endEv(2, "completed"), endEv(1, "completed"))
	if !c.EndedAt.Equal(at(1)) {
		t.Fatalf("EndedAt = %v", c.EndedAt)
	}
}

func TestApply_EndedReasonFollowsEarliestEnd(t *testing.T) {
	_, c, _ := applyAll(endEv(2, "completed"), endEv(1, "abandoned"))
	if c.EndReason != "abandoned" {
		t.Fatalf("EndReason = %q, want abandoned (earliest end)", c.EndReason)
	}
	_, c, _ = applyAll(endEv(1, "abandoned"), endEv(2, "completed"))
	if c.EndReason != "abandoned" {
		t.Fatalf("EndReason = %q, want abandoned (later end ignored)", c.EndReason)
	}
	_, c, _ = applyAll(endEv(1, "abandoned"), endEv(1, "completed"))
	if c.EndReason != "abandoned" {
		t.Fatalf("EndReason = %q, want existing reason kept on equal time", c.EndReason)
	}
}

func TestApply_RingingNeverOverridesAnsweredAgent(t *testing.T) {
	_, c, _ := applyAll(callEv(event.CallAnswered, 5, "a2"), callEv(event.CallRinging, 3, "a1"))
	if c.AgentID != "a2" {
		t.Fatalf("answered then ringing: AgentID = %q, want a2", c.AgentID)
	}
	_, c, _ = applyAll(callEv(event.CallRinging, 3, "a1"), callEv(event.CallAnswered, 5, "a2"))
	if c.AgentID != "a2" {
		t.Fatalf("ringing then answered: AgentID = %q, want a2", c.AgentID)
	}
	_, c, _ = applyAll(callEv(event.CallRinging, 3, "a1"))
	if c.AgentID != "a1" {
		t.Fatalf("ringing only: AgentID = %q, want a1", c.AgentID)
	}
	// Two ringings, no answer: the earliest ringing names the agent in either order.
	for _, order := range [][]event.Event{
		{callEv(event.CallRinging, 3, "a1"), callEv(event.CallRinging, 7, "a2")},
		{callEv(event.CallRinging, 7, "a2"), callEv(event.CallRinging, 3, "a1")},
	} {
		if _, c, _ = applyAll(order...); c.AgentID != "a1" {
			t.Fatalf("two ringings: AgentID = %q, want a1", c.AgentID)
		}
	}
}

func TestMerge_LateRingingAfterEnd(t *testing.T) {
	_, c, _ := applyAll(callEv(event.CallQueued, 0, ""), callEv(event.CallAnswered, 5, "a1"),
		endEv(60, "completed"), callEv(event.CallRinging, 3, "a1"))
	if c.Status() != StatusCompleted {
		t.Fatalf("Status = %q, want completed", c.Status())
	}
}

func TestApply_AgentLatestWins(t *testing.T) {
	_, _, a := applyAll(agentEv("e2", 2, "on_call", "Ann B"), agentEv("e1", 1, "available", "Ann A"))
	if a.Status != "on_call" || a.Name != "Ann B" || !a.StatusAt.Equal(at(2)) || a.StatusEventID != "e2" {
		t.Fatalf("got %+v, want on_call/Ann B from e2", a)
	}
	_, _, a = applyAll(agentEv("e1", 1, "available", "Ann A"), agentEv("e2", 2, "on_call", "Ann B"))
	if a.Status != "on_call" || a.Name != "Ann B" {
		t.Fatalf("in order: got %+v", a)
	}
	for _, order := range [][]event.Event{
		{agentEv("e9", 1, "break", "Nine"), agentEv("e10", 1, "offline", "Ten")},
		{agentEv("e10", 1, "offline", "Ten"), agentEv("e9", 1, "break", "Nine")},
	} {
		_, _, a = applyAll(order...)
		if a.Status != "break" || a.Name != "Nine" || a.StatusEventID != "e9" {
			t.Fatalf("tie: got %+v, want e9 (lexically greater) to win", a)
		}
	}
}

func TestApply_AgentNameKeptWhenNewerStatusHasNone(t *testing.T) {
	_, _, a := applyAll(agentEv("e1", 1, "available", "Ann"), agentEv("e2", 2, "on_call", ""))
	if a.Status != "on_call" || a.StatusEventID != "e2" || a.Name != "Ann" {
		t.Fatalf("got %+v, want on_call from e2 keeping the name Ann", a)
	}
	_, _, a = applyAll(agentEv("e1", 1, "available", "Ann"), agentEv("e2", 2, "on_call", ""), agentEv("e3", 3, "break", "Ann B"))
	if a.Name != "Ann B" {
		t.Fatalf("got %+v, want a newer non-empty name to replace it", a)
	}
}

func TestApply_UnannouncedAgentCreatedWithoutStatus(t *testing.T) {
	_, c, a := applyAll(callEv(event.CallAnswered, 5, "a1"))
	if a.Status != "" || a.StatusAt != nil || a.Name != "" {
		t.Fatalf("agent = %+v, want no status", a)
	}
	if a.RunID != "r1" || a.AgentID != "a1" || c.AgentID != "a1" {
		t.Fatalf("keys lost: agent %+v call %+v", a, c)
	}
}

func TestApply_RunClock(t *testing.T) {
	e1 := callEv(event.CallAnswered, 5, "")
	e1.ReceivedAt = at(100)
	e2 := callEv(event.CallQueued, 1, "")
	e2.ReceivedAt = at(102)
	e3 := endEv(9, "completed")
	e3.ReceivedAt = at(101)
	r, _, _ := applyAll(e1, e2, e3)
	if !r.FirstEventAt.Equal(at(1)) || !r.LastOccurredAt.Equal(at(9)) || !r.LastReceivedAt.Equal(at(102)) {
		t.Fatalf("run = %+v", r)
	}
}

func TestApply_RunOnlyEvent(t *testing.T) {
	// An event that touches neither a call nor an agent row still advances the run clock.
	var r Run
	Apply(&Touched{Run: &r}, callEv(event.CallQueued, 4, ""))
	if !r.FirstEventAt.Equal(at(4)) || !r.LastOccurredAt.Equal(at(4)) {
		t.Fatalf("run = %+v", r)
	}
	// A nil run is allowed too.
	Apply(&Touched{}, callEv(event.CallQueued, 4, ""))
}

func ptr(sec int) *time.Time { t := at(sec); return &t }

func TestCall_Status(t *testing.T) {
	cases := []struct {
		name string
		c    Call
		want CallStatus
	}{
		{"in_progress", Call{AnsweredAt: ptr(1)}, StatusInProgress},
		{"completed", Call{AnsweredAt: ptr(1), EndedAt: ptr(2), EndReason: "completed"}, StatusCompleted},
		{"answered then abandoned reason", Call{AnsweredAt: ptr(1), EndedAt: ptr(2), EndReason: "abandoned"}, StatusCompleted},
		{"abandoned", Call{EndedAt: ptr(2), EndReason: "abandoned"}, StatusAbandoned},
		{"ended_unanswered", Call{EndedAt: ptr(2), EndReason: "completed"}, StatusEndedUnanswered},
		{"waiting", Call{QueuedAt: ptr(0)}, StatusWaiting},
	}
	for _, tc := range cases {
		if got := tc.c.Status(); got != tc.want {
			t.Errorf("%s: Status = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestCall_WaitMillis(t *testing.T) {
	q, _ := time.Parse(time.RFC3339Nano, "2026-12-24T10:00:00.000Z")
	a, _ := time.Parse(time.RFC3339Nano, "2026-12-24T10:00:20.000Z")
	if ms, ok := (Call{QueuedAt: &q, AnsweredAt: &a}).WaitMillis(); !ok || ms != 20000 {
		t.Fatalf("WaitMillis = %d,%v want 20000,true", ms, ok)
	}
	if _, ok := (Call{AnsweredAt: &a}).WaitMillis(); ok {
		t.Fatal("missing queued: want ok=false")
	}
	if _, ok := (Call{QueuedAt: &q}).WaitMillis(); ok {
		t.Fatal("missing answered: want ok=false")
	}
}
