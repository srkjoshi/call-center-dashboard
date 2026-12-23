package stats

import (
	"encoding/json"
	"reflect"
	"sort"
	"testing"
	"time"

	"callcenter/internal/domain"
)

var t0 = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

func ms(n int64) *time.Time { t := t0.Add(time.Duration(n) * time.Millisecond); return &t }

func answered(waitMs int64) domain.Call {
	return domain.Call{QueuedAt: ms(0), AnsweredAt: ms(waitMs)}
}

func TestStats_Empty(t *testing.T) {
	if got := Compute(nil, nil); got != (Stats{}) {
		t.Fatalf("Compute(nil,nil) = %+v, want zero", got)
	}
}

func TestStats_SLABoundary(t *testing.T) {
	var calls []domain.Call
	for _, w := range []int64{20000, 20000, 20001, 20001, 19999, 5000} {
		calls = append(calls, answered(w))
	}
	got := Compute(calls, nil)
	if got.SLAPercent != 66.7 || got.AvgWaitSeconds != 17.5 || got.Answered != 6 || got.TotalCalls != 6 {
		t.Fatalf("got %+v, want sla 66.7 avg 17.5", got)
	}
}

func TestStats_SLABoundaryIsExact(t *testing.T) {
	cases := []struct {
		wait   time.Duration
		within bool
	}{
		{20 * time.Second, true},
		{20*time.Second + 400*time.Microsecond, false}, // 20000 whole ms, but past 20 s
		{20*time.Second + time.Millisecond, false},
		{20*time.Second - time.Millisecond, true},
	}
	for _, c := range cases {
		answeredAt := t0.Add(c.wait)
		got := Compute([]domain.Call{{QueuedAt: &t0, AnsweredAt: &answeredAt}}, nil)
		if want := map[bool]float64{true: 100, false: 0}[c.within]; got.SLAPercent != want {
			t.Errorf("wait %v: sla %v, want %v", c.wait, got.SLAPercent, want)
		}
	}
}

func TestStats_MissingQueued(t *testing.T) {
	calls := []domain.Call{{AnsweredAt: ms(3000)}, answered(10000)}
	got := Compute(calls, nil)
	if got.Answered != 2 || got.AvgWaitSeconds != 10.0 || got.SLAPercent != 50.0 {
		t.Fatalf("got %+v, want answered 2 avg 10.0 sla 50.0", got)
	}
}

func TestStats_Buckets(t *testing.T) {
	calls := []domain.Call{
		{QueuedAt: ms(0), AnsweredAt: ms(1000), EndedAt: ms(9000), EndReason: "completed"}, // completed
		{QueuedAt: ms(0), EndedAt: ms(9000), EndReason: "abandoned"},                       // abandoned
		{QueuedAt: ms(0), AnsweredAt: ms(1000)},                                            // in_progress
		{QueuedAt: ms(0)},                                                                  // waiting
		{QueuedAt: ms(0), EndedAt: ms(9000), EndReason: "completed"},                       // ended_unanswered
	}
	got := Compute(calls, nil)
	want := Stats{TotalCalls: 5, Answered: 2, Abandoned: 1, InProgress: 1, Waiting: 1,
		AvgWaitSeconds: 1.0, SLAPercent: 66.7}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestStats_AbandonedAfterAnswerIsNotAbandoned(t *testing.T) {
	calls := []domain.Call{{QueuedAt: ms(0), AnsweredAt: ms(1000), EndedAt: ms(9000), EndReason: "abandoned"}}
	got := Compute(calls, nil)
	if got.Abandoned != 0 || got.Answered != 1 || got.SLAPercent != 100 {
		t.Fatalf("got %+v, want answered 1 abandoned 0", got)
	}
}

func TestStats_AgentsExcludeUnannounced(t *testing.T) {
	var agents []domain.Agent
	for _, s := range []string{"available", "on_call", "break", "offline", ""} {
		agents = append(agents, domain.Agent{Status: s})
	}
	got := Compute(nil, agents).Agents
	if got != (AgentCounts{Available: 1, OnCall: 1, Break: 1, Offline: 1}) {
		t.Fatalf("agents = %+v", got)
	}
}

func keys(t *testing.T, raw []byte) []string {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	var ks []string
	for k, v := range m {
		ks = append(ks, k)
		if k == "agents" {
			for _, sub := range keys(t, v) {
				ks = append(ks, "agents."+sub)
			}
		}
	}
	sort.Strings(ks)
	return ks
}

func TestStats_JSONShape(t *testing.T) {
	// The example from ASSIGNMENT.md's stats contract.
	example := `{"total_calls":40,"answered":30,"abandoned":7,"in_progress":4,"waiting":3,
	  "avg_wait_seconds":24.4,"sla_percent":37.8,
	  "agents":{"available":3,"on_call":4,"break":1,"offline":0}}`
	raw, err := json.Marshal(Compute(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := keys(t, raw), keys(t, []byte(example)); !reflect.DeepEqual(got, want) {
		t.Fatalf("keys = %v, want %v", got, want)
	}
}
