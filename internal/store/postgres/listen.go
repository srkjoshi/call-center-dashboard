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
// blocks until ctx is done and returns ctx.Err(). A failed connect, LISTEN or
// wait is logged at WARN and retried after a 1 s backoff.
//
// Notifications sent while disconnected are lost, so after every successful
// LISTEN (the first and each reconnect) Listen calls fn("") once before any
// run id: an empty runID means "notifications may have been missed — refresh
// everything".
func (db *DB) Listen(ctx context.Context, fn func(runID string)) error {
	for {
		err := db.listenOnce(ctx, fn) // never nil: it returns only on failure
		if ctx.Err() == nil {
			db.log.WarnContext(ctx, "listen: reconnecting", "err", err)
		}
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
	if err == nil {
		fn("") // anything sent before this LISTEN was missed
	}
	for err == nil {
		var n *pgconn.Notification
		if n, err = conn.WaitForNotification(ctx); err == nil {
			fn(n.Payload)
		}
	}
	return err
}
