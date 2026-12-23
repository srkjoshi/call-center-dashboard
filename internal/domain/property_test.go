package domain

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"sort"
	"testing"

	"callcenter/internal/event"
)

// fixture is one run covering every outcome the merges must handle.
func fixture() []event.Event {
	var evs []event.Event
	n := 0
	add := func(typ event.Type, sec int, call, agent string, d event.Data) {
		n++
		evs = append(evs, event.Event{EventID: fmt.Sprintf("e%d", n), RunID: "r1", Type: typ,
			OccurredAt: at(sec), CallID: call, AgentID: agent, Data: d, ReceivedAt: at(1000 + n)})
	}
	status := func(sec int, agent, s, name string) {
		add(event.AgentStatusChanged, sec, "", agent, event.Data{Status: s, Name: name})
	}
	q := event.Data{From: "+15550001", Queue: "sales"}
	done := event.Data{Reason: "completed"}
	gone := event.Data{Reason: "abandoned"}

	status(0, "a1", "available", "Ann")
	status(0, "a2", "available", "Bob")
	status(0, "a3", "available", "Cy")
	status(0, "a4", "available", "Di")
	// c1 completed, with ringing.
	add(event.CallQueued, 1, "c1", "", q)
	add(event.CallRinging, 3, "c1", "a1", event.Data{})
	add(event.CallAnswered, 5, "c1", "a1", event.Data{})
	status(5, "a1", "on_call", "Ann")
	add(event.CallEnded, 60, "c1", "", done)
	status(60, "a1", "available", "Ann")
	// c2 abandoned.
	add(event.CallQueued, 2, "c2", "", q)
	add(event.CallEnded, 40, "c2", "", gone)
	// c3 in progress.
	add(event.CallQueued, 10, "c3", "", q)
	add(event.CallRinging, 12, "c3", "a2", event.Data{})
	add(event.CallAnswered, 14, "c3", "a2", event.Data{})
	status(14, "a2", "on_call", "Bob")
	// c4 waiting.
	add(event.CallQueued, 20, "c4", "", q)
	// c5 ringing skipped, completed.
	add(event.CallQueued, 21, "c5", "", q)
	add(event.CallAnswered, 30, "c5", "a3", event.Data{})
	add(event.CallEnded, 90, "c5", "", done)
	// c6 late ringing after end (ringing occurred before answer, arrives late in a shuffle).
	add(event.CallQueued, 22, "c6", "", q)
	add(event.CallAnswered, 25, "c6", "a4", event.Data{})
	add(event.CallEnded, 70, "c6", "", done)
	add(event.CallRinging, 24, "c6", "a4", event.Data{})
	// c7 answered by an unannounced agent.
	add(event.CallQueued, 23, "c7", "", q)
	add(event.CallRinging, 26, "c7", "a9", event.Data{})
	add(event.CallAnswered, 28, "c7", "a9", event.Data{})
	// c8 missing call.queued.
	add(event.CallAnswered, 35, "c8", "a3", event.Data{})
	add(event.CallEnded, 80, "c8", "", done)
	// c9 ended unanswered, with a duplicate-ish second end.
	add(event.CallQueued, 36, "c9", "", q)
	add(event.CallEnded, 50, "c9", "", done)
	add(event.CallEnded, 55, "c9", "", gone)
	// a3 to break, a4 offline; a tie at the same instant.
	status(95, "a3", "break", "Cy")
	status(100, "a4", "offline", "Di")
	status(100, "a4", "available", "Di")
	// a ringing by another agent before the answer on c3.
	add(event.CallRinging, 11, "c3", "a1", event.Data{})
	add(event.CallQueued, 9, "c3", "", event.Data{From: "+15550002", Queue: "support"})
	return evs
}

type state struct {
	run    Run
	calls  map[string]*Call
	agents map[string]*Agent
}

func fold(evs []event.Event) RunState {
	s := state{calls: map[string]*Call{}, agents: map[string]*Agent{}}
	for _, ev := range evs {
		t := &Touched{Run: &s.run}
		wantCall, wantAgent := Targets(ev)
		if wantCall {
			if s.calls[ev.CallID] == nil {
				s.calls[ev.CallID] = &Call{RunID: ev.RunID, CallID: ev.CallID}
			}
			t.Call = s.calls[ev.CallID]
		}
		if wantAgent {
			if s.agents[ev.AgentID] == nil {
				s.agents[ev.AgentID] = &Agent{RunID: ev.RunID, AgentID: ev.AgentID}
			}
			t.Agent = s.agents[ev.AgentID]
		}
		Apply(t, ev)
	}
	rs := RunState{Run: s.run}
	for _, c := range s.calls {
		rs.Calls = append(rs.Calls, *c)
	}
	for _, a := range s.agents {
		rs.Agents = append(rs.Agents, *a)
	}
	sort.Slice(rs.Calls, func(i, j int) bool { return rs.Calls[i].CallID < rs.Calls[j].CallID })
	sort.Slice(rs.Agents, func(i, j int) bool { return rs.Agents[i].AgentID < rs.Agents[j].AgentID })
	return rs
}

func TestApply_OrderAndDuplicateIndependence(t *testing.T) {
	evs := fixture()
	want := fold(evs)

	// Sanity: the fixture really covers every outcome.
	seen := map[CallStatus]bool{}
	for _, c := range want.Calls {
		seen[c.Status()] = true
	}
	for _, s := range []CallStatus{StatusCompleted, StatusAbandoned, StatusInProgress, StatusWaiting, StatusEndedUnanswered} {
		if !seen[s] {
			t.Fatalf("fixture has no %s call", s)
		}
	}

	for seed := uint64(0); seed < 500; seed++ {
		r := rand.New(rand.NewPCG(seed, 0))
		got := append([]event.Event(nil), evs...)
		for _, ev := range evs {
			if r.Float64() < 0.3 {
				got = append(got, ev)
			}
		}
		r.Shuffle(len(got), func(i, j int) { got[i], got[j] = got[j], got[i] })
		rs := fold(got)
		if !reflect.DeepEqual(rs.Calls, want.Calls) {
			t.Fatalf("seed %d: calls differ\n got %+v\nwant %+v", seed, rs.Calls, want.Calls)
		}
		if !reflect.DeepEqual(rs.Agents, want.Agents) {
			t.Fatalf("seed %d: agents differ\n got %+v\nwant %+v", seed, rs.Agents, want.Agents)
		}
		if !rs.Run.LastOccurredAt.Equal(want.Run.LastOccurredAt) || !rs.Run.FirstEventAt.Equal(want.Run.FirstEventAt) ||
			!rs.Run.LastReceivedAt.Equal(want.Run.LastReceivedAt) {
			t.Fatalf("seed %d: run differs: %+v vs %+v", seed, rs.Run, want.Run)
		}
	}
}
