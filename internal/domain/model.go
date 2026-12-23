// Package domain holds the run projection (calls, agents, run clock) and the
// pure, order-independent merges that build it from events.
package domain

import "time"

// CallStatus is derived from a call's facts; it is never stored.
type CallStatus string

const (
	StatusWaiting         CallStatus = "waiting"
	StatusInProgress      CallStatus = "in_progress"
	StatusCompleted       CallStatus = "completed"
	StatusAbandoned       CallStatus = "abandoned"
	StatusEndedUnanswered CallStatus = "ended_unanswered"
)

// Call is one call's merged facts. Nil times mean "not seen yet".
type Call struct {
	RunID, CallID                            string
	QueuedAt, RingingAt, AnsweredAt, EndedAt *time.Time
	EndReason, AgentID, From, Queue          string
}

// Status derives the call's status from its facts (spec §7).
func (c Call) Status() CallStatus {
	switch {
	case c.AnsweredAt != nil && c.EndedAt == nil:
		return StatusInProgress
	case c.AnsweredAt != nil:
		return StatusCompleted
	case c.EndedAt == nil:
		return StatusWaiting
	case c.EndReason == "abandoned":
		return StatusAbandoned
	default:
		return StatusEndedUnanswered
	}
}

// WaitMillis is answered_at - queued_at in integer milliseconds; false if either is unknown.
func (c Call) WaitMillis() (int64, bool) {
	if c.QueuedAt == nil || c.AnsweredAt == nil {
		return 0, false
	}
	return c.AnsweredAt.Sub(*c.QueuedAt).Milliseconds(), true
}

// Agent is one agent's current status. Status "" means never announced.
type Agent struct {
	RunID, AgentID, Name, Status string
	StatusAt                     *time.Time
	StatusEventID                string
}

// Run is the run's clock. Zero times mean "unset".
type Run struct {
	RunID                                        string
	FirstEventAt, LastOccurredAt, LastReceivedAt time.Time
}

// RunState is a run's full projection.
type RunState struct {
	Run    Run
	Calls  []Call
	Agents []Agent
}

// Touched holds the rows one event may change; nil means not touched.
type Touched struct {
	Run   *Run
	Call  *Call
	Agent *Agent
}
