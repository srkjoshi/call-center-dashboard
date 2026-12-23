// Package live builds run snapshots and pushes them to dashboard clients over
// SSE through a hub that coalesces change notifications per run.
package live

import (
	"cmp"
	"context"
	"slices"
	"time"

	"callcenter/internal/domain"
	"callcenter/internal/stats"
)

// liveWindow is how recently an event must have arrived (wall time) for the
// run to count as live.
const liveWindow = 5 * time.Second

// recentLimit caps the ended calls in a snapshot.
const recentLimit = 20

// CallView is one call as the dashboard shows it. WaitSeconds is nil when unknown.
type CallView struct {
	CallID      string     `json:"call_id"`
	Status      string     `json:"status"`
	AgentID     string     `json:"agent_id"`
	From        string     `json:"from"`
	QueuedAt    *time.Time `json:"queued_at"`
	AnsweredAt  *time.Time `json:"answered_at"`
	EndedAt     *time.Time `json:"ended_at"`
	WaitSeconds *float64   `json:"wait_seconds"`
}

// AgentView is one agent as the dashboard shows it.
type AgentView struct {
	AgentID  string     `json:"agent_id"`
	Name     string     `json:"name"`
	Status   string     `json:"status"` // "unannounced" when never announced
	StatusAt *time.Time `json:"status_at"`
}

// Snapshot is a run's full dashboard state. Its slices are never nil.
type Snapshot struct {
	RunID      string      `json:"run_id"`
	RunNow     time.Time   `json:"run_now"`
	Live       bool        `json:"live"`
	Stats      stats.Stats `json:"stats"`
	Waiting    []CallView  `json:"waiting"`
	InProgress []CallView  `json:"in_progress"`
	Agents     []AgentView `json:"agents"`
	Recent     []CallView  `json:"recent"`
}

// Loader loads a run's current snapshot.
type Loader func(ctx context.Context, runID string) (Snapshot, error)

// StoreLoader returns a Loader that reads the run's state with get and builds
// its snapshot at now().
func StoreLoader(get func(ctx context.Context, runID string) (domain.RunState, error), now func() time.Time) Loader {
	return func(ctx context.Context, runID string) (Snapshot, error) {
		rs, err := get(ctx, runID)
		if err != nil {
			return Snapshot{}, err
		}
		return BuildSnapshot(rs, now()), nil
	}
}

// BuildSnapshot derives the dashboard snapshot from a run's projection.
// Waiting calls are oldest first, in-progress calls by answer time, agents by
// id, and Recent holds the 20 most recently ended calls, newest first.
func BuildSnapshot(rs domain.RunState, wallNow time.Time) Snapshot {
	s := Snapshot{
		RunID:      rs.Run.RunID,
		RunNow:     rs.Run.LastOccurredAt,
		Live:       !rs.Run.LastReceivedAt.IsZero() && wallNow.Sub(rs.Run.LastReceivedAt) < liveWindow,
		Stats:      stats.Compute(rs.Calls, rs.Agents),
		Waiting:    []CallView{},
		InProgress: []CallView{},
		Agents:     []AgentView{},
		Recent:     []CallView{},
	}
	for _, c := range rs.Calls {
		switch st := c.Status(); st {
		case domain.StatusWaiting:
			s.Waiting = append(s.Waiting, view(c, st, waitingSeconds(c, s.RunNow)))
		case domain.StatusInProgress:
			s.InProgress = append(s.InProgress, view(c, st, answeredSeconds(c)))
		default:
			s.Recent = append(s.Recent, view(c, st, answeredSeconds(c)))
		}
	}
	slices.SortFunc(s.Waiting, func(a, b CallView) int { return byTime(a.QueuedAt, b.QueuedAt, a.CallID, b.CallID) })
	slices.SortFunc(s.InProgress, func(a, b CallView) int { return byTime(a.AnsweredAt, b.AnsweredAt, a.CallID, b.CallID) })
	slices.SortFunc(s.Recent, func(a, b CallView) int { return byTime(b.EndedAt, a.EndedAt, a.CallID, b.CallID) })
	s.Recent = s.Recent[:min(len(s.Recent), recentLimit)]

	for _, a := range rs.Agents {
		status := a.Status
		if status == "" {
			status = "unannounced"
		}
		s.Agents = append(s.Agents, AgentView{AgentID: a.AgentID, Name: a.Name, Status: status, StatusAt: a.StatusAt})
	}
	slices.SortFunc(s.Agents, func(a, b AgentView) int { return cmp.Compare(a.AgentID, b.AgentID) })
	return s
}

func view(c domain.Call, st domain.CallStatus, wait *float64) CallView {
	return CallView{
		CallID: c.CallID, Status: string(st), AgentID: c.AgentID, From: c.From,
		QueuedAt: c.QueuedAt, AnsweredAt: c.AnsweredAt, EndedAt: c.EndedAt, WaitSeconds: wait,
	}
}

// waitingSeconds is run_now - queued_at, on the run's simulated clock.
func waitingSeconds(c domain.Call, runNow time.Time) *float64 {
	if c.QueuedAt == nil || runNow.IsZero() {
		return nil
	}
	return seconds(runNow.Sub(*c.QueuedAt).Milliseconds())
}

// answeredSeconds is the call's answered wait, nil if it was never answered.
func answeredSeconds(c domain.Call) *float64 {
	ms, ok := c.WaitMillis()
	if !ok {
		return nil
	}
	return seconds(ms)
}

func seconds(ms int64) *float64 {
	s := float64(ms) / 1000
	return &s
}

// byTime orders by x then y ascending (nil times last), then by id.
func byTime(x, y *time.Time, idX, idY string) int {
	switch {
	case x == nil && y == nil:
	case x == nil:
		return 1
	case y == nil:
		return -1
	default:
		if c := x.Compare(*y); c != 0 {
			return c
		}
	}
	return cmp.Compare(idX, idY)
}
