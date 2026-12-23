package store

import (
	"context"
	"errors"
)

// Notifier announces that a run's projection changed.
type Notifier interface {
	Notify(ctx context.Context, runID string) error
}

// NotifierFunc adapts a function to a Notifier.
type NotifierFunc func(ctx context.Context, runID string) error

// Notify calls f.
func (f NotifierFunc) Notify(ctx context.Context, runID string) error { return f(ctx, runID) }

// MultiNotifier returns a Notifier that notifies every one of ns in order,
// even after a failure, and returns their errors joined.
func MultiNotifier(ns ...Notifier) Notifier {
	return NotifierFunc(func(ctx context.Context, runID string) error {
		var errs []error
		for _, n := range ns {
			errs = append(errs, n.Notify(ctx, runID))
		}
		return errors.Join(errs...)
	})
}
