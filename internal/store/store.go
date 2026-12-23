// Package store defines the event log and projection store the service runs on.
package store

import (
	"context"
	"errors"
	"time"

	"callcenter/internal/domain"
	"callcenter/internal/event"
)

// ErrNotFound is returned when an operation names an event the store doesn't hold.
var ErrNotFound = errors.New("store: not found")

// MaxAttempts is the number of failed projection attempts after which an event is marked failed.
const MaxAttempts = 5

// EventLog is the durable, deduplicating log of accepted events.
type EventLog interface {
	// InsertBatch stores evs in one commit. evs have distinct EventIDs.
	// inserted[i] reports whether evs[i] was new.
	InsertBatch(ctx context.Context, evs []event.Event) (inserted []bool, err error)
}

// Store is the event log plus the per-run projection built from it.
type Store interface {
	EventLog
	// Project applies ev to its run, call and agent rows and marks it processed,
	// atomically. Projecting an event again is a no-op apart from processed_at.
	Project(ctx context.Context, ev event.Event) error
	// MarkAttemptFailed counts a failed projection attempt; failed is true once
	// the event reaches MaxAttempts and is excluded from Unprocessed.
	MarkAttemptFailed(ctx context.Context, eventID string) (failed bool, err error)
	// Unprocessed lists events neither processed nor failed, received at least
	// olderThan ago, oldest first, at most limit.
	Unprocessed(ctx context.Context, olderThan time.Duration, limit int) ([]event.Event, error)
	// Pending reports whether runID has events that are neither processed nor failed.
	Pending(ctx context.Context, runID string) (bool, error)
	// RunState returns the run's projection, calls by call_id and agents by
	// agent_id. An unknown run gives a zero RunState with Run.RunID set.
	RunState(ctx context.Context, runID string) (domain.RunState, error)
	// ListRuns returns runs by LastReceivedAt, newest first, at most limit.
	ListRuns(ctx context.Context, limit int) ([]domain.Run, error)
	Ping(ctx context.Context) error
}

// Notifier announces that a run's projection changed.
type Notifier interface {
	Notify(ctx context.Context, runID string) error
}
