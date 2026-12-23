package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// channel is the LISTEN/NOTIFY channel; payloads are run ids.
const channel = "run_changed"

// listenBackoff is the pause before reconnecting a lost listener.
const listenBackoff = time.Second

// Notify announces that runID's projection changed.
func (db *DB) Notify(ctx context.Context, runID string) error {
	_, err := db.pool.Exec(ctx, `SELECT pg_notify('`+channel+`', $1)`, runID)
	return err
}

// Listen calls fn with the run id of every notification on run_changed. It
// blocks until ctx is done and returns ctx.Err(); a lost connection is
// re-established after a 1 s backoff. Notifications sent while disconnected
// are lost, so consumers should resync from RunState after a reconnect.
func (db *DB) Listen(ctx context.Context, fn func(runID string)) error {
	for {
		_ = db.listenOnce(ctx, fn) // any error means reconnect, or stop if ctx is done
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(listenBackoff):
		}
	}
}

// listenOnce listens on one dedicated connection until it fails.
func (db *DB) listenOnce(ctx context.Context, fn func(runID string)) error {
	c, err := db.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// A LISTENing connection must never go back to the pool.
	conn := c.Hijack()
	defer conn.Close(context.Background()) //nolint:errcheck // best effort on a dead or done connection

	_, err = conn.Exec(ctx, "LISTEN "+channel)
	for err == nil {
		var n *pgconn.Notification
		if n, err = conn.WaitForNotification(ctx); err == nil {
			fn(n.Payload)
		}
	}
	return err
}
