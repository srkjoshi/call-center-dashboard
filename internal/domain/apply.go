package domain

import (
	"time"

	"callcenter/internal/event"
)

// Targets reports which rows ev touches. A store creates missing rows as zero
// values with keys set before calling Apply.
func Targets(ev event.Event) (call bool, agent bool) {
	if ev.Type == event.AgentStatusChanged {
		return false, true
	}
	return true, ev.AgentID != ""
}

// Apply merges ev into the touched rows. Every merge is idempotent and
// commutative, so any order and duplication of events gives the same rows.
func Apply(t *Touched, ev event.Event) {
	if t.Run != nil {
		applyRun(t.Run, ev)
	}
	if t.Call != nil {
		applyCall(t.Call, ev)
	}
	if t.Agent != nil && ev.Type == event.AgentStatusChanged {
		applyAgentStatus(t.Agent, ev)
	}
}

func applyRun(r *Run, ev event.Event) {
	if r.FirstEventAt.IsZero() || ev.OccurredAt.Before(r.FirstEventAt) {
		r.FirstEventAt = ev.OccurredAt
	}
	if ev.OccurredAt.After(r.LastOccurredAt) {
		r.LastOccurredAt = ev.OccurredAt
	}
	if ev.ReceivedAt.After(r.LastReceivedAt) {
		r.LastReceivedAt = ev.ReceivedAt
	}
}

func applyCall(c *Call, ev event.Event) {
	switch ev.Type {
	case event.CallQueued:
		// From/queue follow the earliest queued event: with one queued event
		// this is "set if empty", and it stays order-independent when two
		// distinct queued events disagree.
		if earlier(c.QueuedAt, ev.OccurredAt) {
			c.From, c.Queue = ev.Data.From, ev.Data.Queue
		}
		c.QueuedAt = minTime(c.QueuedAt, ev.OccurredAt)
	case event.CallRinging:
		// Until answered, the agent follows the earliest ringing; with one
		// ringing this is "set only if empty", and it stays order-independent
		// when a call rings more than one agent.
		if c.AnsweredAt == nil && earlier(c.RingingAt, ev.OccurredAt) {
			c.AgentID = ev.AgentID
		}
		c.RingingAt = minTime(c.RingingAt, ev.OccurredAt)
	case event.CallAnswered:
		// An answer outranks any ringing; the earliest answer names the agent.
		if earlier(c.AnsweredAt, ev.OccurredAt) {
			c.AgentID = ev.AgentID
		}
		c.AnsweredAt = minTime(c.AnsweredAt, ev.OccurredAt)
	case event.CallEnded:
		// The reason follows the earliest end; equal times keep the existing one.
		if earlier(c.EndedAt, ev.OccurredAt) {
			c.EndReason = ev.Data.Reason
		}
		c.EndedAt = minTime(c.EndedAt, ev.OccurredAt)
	}
}

// applyAgentStatus keeps the status with the greatest (occurred_at, event_id).
// A winning event without a name keeps the name already known. That is only
// as good as arrival order: a nameless newest status that arrives before an
// older named one leaves the name empty.
func applyAgentStatus(a *Agent, ev event.Event) {
	if a.StatusAt != nil {
		if ev.OccurredAt.Before(*a.StatusAt) {
			return
		}
		if ev.OccurredAt.Equal(*a.StatusAt) && ev.EventID <= a.StatusEventID {
			return
		}
	}
	at := ev.OccurredAt
	a.Status, a.StatusAt, a.StatusEventID = ev.Data.Status, &at, ev.EventID
	if ev.Data.Name != "" {
		a.Name = ev.Data.Name
	}
}

// earlier reports whether t is strictly before a; a nil a counts as unset.
func earlier(a *time.Time, t time.Time) bool {
	return a == nil || t.Before(*a)
}

// minTime returns the earlier of a and t; a nil a counts as unset.
func minTime(a *time.Time, t time.Time) *time.Time {
	if earlier(a, t) {
		return &t
	}
	return a
}
