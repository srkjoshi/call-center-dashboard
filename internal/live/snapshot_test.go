package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"callcenter/internal/domain"
	"callcenter/internal/stats"
)

var t0 = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

func at(sec float64) *time.Time {
	t := t0.Add(time.Duration(sec * float64(time.Second)))
	return &t
}

func fixture() domain.RunState {
	runNow := t0.Add(100 * time.Second)
	rs := domain.RunState{
		Run: domain.Run{RunID: "r", FirstEventAt: t0, LastOccurredAt: runNow, LastReceivedAt: t0.Add(time.Hour)},
		Agents: []domain.Agent{
			{RunID: "r", AgentID: "a2", Name: "Bea", Status: "on_call", StatusAt: at(5)},
			{RunID: "r", AgentID: "a1", Name: "Al"},
		},
	}
	// Waiting: queued at 90 s, 70 s, 70 s (tie broken by id), and one with no queued_at.
	rs.Calls = append(rs.Calls,
		domain.Call{RunID: "r", CallID: "w-late", QueuedAt: at(90), From: "+1"},
		domain.Call{RunID: "r", CallID: "w-b", QueuedAt: at(70)},
		domain.Call{RunID: "r", CallID: "w-a", QueuedAt: at(70)},
		domain.Call{RunID: "r", CallID: "w-unknown2"},
		domain.Call{RunID: "r", CallID: "w-unknown", RingingAt: at(1)},
		// In progress: answered at 60 and 50 s; one with no queued_at.
		domain.Call{RunID: "r", CallID: "p-2", QueuedAt: at(40), AnsweredAt: at(60), AgentID: "a2"},
		domain.Call{RunID: "r", CallID: "p-1", QueuedAt: at(48.5), AnsweredAt: at(50), AgentID: "a1"},
		domain.Call{RunID: "r", CallID: "p-0", AnsweredAt: at(50)},
	)
	// 25 ended calls, ended at 1..25 s; even ones answered, odd ones abandoned.
	for i := 1; i <= 25; i++ {
		c := domain.Call{RunID: "r", CallID: fmt.Sprintf("e-%02d", i), QueuedAt: at(0), EndedAt: at(float64(i))}
		if i%2 == 0 {
			c.AnsweredAt = at(0.25)
		} else {
			c.EndReason = "abandoned"
		}
		rs.Calls = append(rs.Calls, c)
	}
	// Tie on EndedAt with e-25: ordered by id.
	rs.Calls = append(rs.Calls, domain.Call{RunID: "r", CallID: "e-00", EndedAt: at(25)})
	return rs
}

func ids(cs []CallView) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.CallID
	}
	return out
}

func f(x float64) *float64 { return &x }

func TestBuildSnapshot(t *testing.T) {
	rs := fixture()
	wall := rs.Run.LastReceivedAt.Add(4 * time.Second)
	s := BuildSnapshot(rs, wall)

	if s.RunID != "r" || !s.RunNow.Equal(rs.Run.LastOccurredAt) || !s.Live {
		t.Fatalf("header = %q %v live=%v", s.RunID, s.RunNow, s.Live)
	}
	if want := stats.Compute(rs.Calls, rs.Agents); s.Stats != want {
		t.Fatalf("stats = %+v, want %+v", s.Stats, want)
	}
	if got, want := ids(s.Waiting), []string{"w-a", "w-b", "w-late", "w-unknown", "w-unknown2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("waiting = %v, want %v", got, want)
	}
	wantWaits := []*float64{f(30), f(30), f(10), nil, nil}
	for i, c := range s.Waiting {
		if !reflect.DeepEqual(c.WaitSeconds, wantWaits[i]) {
			t.Fatalf("waiting[%d].WaitSeconds = %v, want %v", i, c.WaitSeconds, wantWaits[i])
		}
		if c.Status != "waiting" {
			t.Fatalf("waiting[%d].Status = %q", i, c.Status)
		}
	}
	if s.Waiting[2].From != "+1" || !s.Waiting[2].QueuedAt.Equal(*at(90)) {
		t.Fatalf("waiting view = %+v", s.Waiting[2])
	}
	if got, want := ids(s.InProgress), []string{"p-0", "p-1", "p-2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("in_progress = %v, want %v", got, want)
	}
	if s.InProgress[0].WaitSeconds != nil || *s.InProgress[1].WaitSeconds != 1.5 || *s.InProgress[2].WaitSeconds != 20 {
		t.Fatalf("in_progress waits = %v %v %v", s.InProgress[0].WaitSeconds, s.InProgress[1].WaitSeconds, s.InProgress[2].WaitSeconds)
	}
	if s.InProgress[1].AgentID != "a1" || s.InProgress[1].Status != "in_progress" {
		t.Fatalf("in_progress view = %+v", s.InProgress[1])
	}

	if len(s.Recent) != 20 {
		t.Fatalf("recent len = %d, want 20", len(s.Recent))
	}
	wantRecent := []string{"e-00", "e-25"}
	for i := 24; i >= 7; i-- {
		wantRecent = append(wantRecent, fmt.Sprintf("e-%02d", i))
	}
	if got := ids(s.Recent); !reflect.DeepEqual(got, wantRecent) {
		t.Fatalf("recent = %v, want %v", got, wantRecent)
	}
	for _, c := range s.Recent {
		switch c.Status {
		case "completed":
			if c.WaitSeconds == nil || *c.WaitSeconds != 0.25 || c.AnsweredAt == nil || c.EndedAt == nil {
				t.Fatalf("completed view = %+v", c)
			}
		case "abandoned", "ended_unanswered":
			if c.WaitSeconds != nil {
				t.Fatalf("unanswered call %s has wait %v", c.CallID, *c.WaitSeconds)
			}
		default:
			t.Fatalf("recent status = %q", c.Status)
		}
	}

	wantAgents := []AgentView{
		{AgentID: "a1", Name: "Al", Status: "unannounced"},
		{AgentID: "a2", Name: "Bea", Status: "on_call", StatusAt: at(5)},
	}
	if !reflect.DeepEqual(s.Agents, wantAgents) {
		t.Fatalf("agents = %+v, want %+v", s.Agents, wantAgents)
	}

	if BuildSnapshot(rs, rs.Run.LastReceivedAt.Add(6*time.Second)).Live {
		t.Fatal("live at 6 s, want false")
	}
	if BuildSnapshot(rs, rs.Run.LastReceivedAt.Add(5*time.Second)).Live {
		t.Fatal("live at exactly 5 s, want false")
	}
}

func TestBuildSnapshot_Empty(t *testing.T) {
	s := BuildSnapshot(domain.RunState{Run: domain.Run{RunID: "r"}}, t0)
	if s.Live {
		t.Fatal("zero LastReceivedAt is live")
	}
	if s.Waiting == nil || s.InProgress == nil || s.Agents == nil || s.Recent == nil {
		t.Fatalf("nil slice in %+v", s)
	}
	if s.Stats != (stats.Stats{}) {
		t.Fatalf("stats = %+v, want zero", s.Stats)
	}
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"run_id":"r","run_now":"0001-01-01T00:00:00Z","live":false,"stats":` + mustJSON(t, stats.Stats{}) +
		`,"waiting":[],"in_progress":[],"agents":[],"recent":[]}`
	if string(b) != want {
		t.Fatalf("json = %s\nwant  %s", b, want)
	}
}

func TestBuildSnapshot_WaitingBeforeRunClock(t *testing.T) {
	// A waiting call with a known queued_at but no run clock yet has an unknown wait.
	rs := domain.RunState{Calls: []domain.Call{{CallID: "c", QueuedAt: at(1)}}}
	if w := BuildSnapshot(rs, t0).Waiting[0].WaitSeconds; w != nil {
		t.Fatalf("wait = %v, want nil", *w)
	}
}

func TestViewJSONFieldNames(t *testing.T) {
	got := mustJSON(t, CallView{CallID: "c", Status: "completed", AgentID: "a", From: "+1",
		QueuedAt: at(0), AnsweredAt: at(1), EndedAt: at(2), WaitSeconds: f(1)})
	want := `{"call_id":"c","status":"completed","agent_id":"a","from":"+1","queued_at":"2026-12-24T10:00:00Z",` +
		`"answered_at":"2026-12-24T10:00:01Z","ended_at":"2026-12-24T10:00:02Z","wait_seconds":1}`
	if got != want {
		t.Fatalf("call json = %s\nwant %s", got, want)
	}
	got = mustJSON(t, AgentView{AgentID: "a", Name: "Al", Status: "unannounced"})
	if want := `{"agent_id":"a","name":"Al","status":"unannounced","status_at":null}`; got != want {
		t.Fatalf("agent json = %s, want %s", got, want)
	}
}

func TestStoreLoader(t *testing.T) {
	rs := fixture()
	wall := rs.Run.LastReceivedAt.Add(time.Second)
	var gotID string
	load := StoreLoader(func(_ context.Context, id string) (domain.RunState, error) {
		gotID = id
		return rs, nil
	}, func() time.Time { return wall })
	s, err := load(t.Context(), "r")
	if err != nil || gotID != "r" {
		t.Fatalf("load = %v, id %q", err, gotID)
	}
	if !reflect.DeepEqual(s, BuildSnapshot(rs, wall)) {
		t.Fatal("snapshot differs from BuildSnapshot")
	}

	boom := errors.New("boom")
	load = StoreLoader(func(context.Context, string) (domain.RunState, error) { return domain.RunState{}, boom },
		func() time.Time { t.Fatal("now called on error"); return time.Time{} })
	if _, err := load(t.Context(), "r"); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func emptyState(run string) domain.RunState { return domain.RunState{Run: domain.Run{RunID: run}} }

func TestByTime(t *testing.T) {
	for _, tc := range []struct {
		x, y     *time.Time
		idX, idY string
		want     int
	}{
		{at(1), at(2), "b", "a", -1},
		{at(2), at(1), "a", "b", 1},
		{at(1), at(1), "a", "b", -1},
		{nil, at(1), "a", "b", 1},
		{at(1), nil, "b", "a", -1},
		{nil, nil, "b", "a", 1},
	} {
		if got := byTime(tc.x, tc.y, tc.idX, tc.idY); got != tc.want {
			t.Fatalf("byTime(%v, %v, %s, %s) = %d, want %d", tc.x, tc.y, tc.idX, tc.idY, got, tc.want)
		}
	}
}
