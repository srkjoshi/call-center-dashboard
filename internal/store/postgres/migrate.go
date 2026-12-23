package postgres

import (
	"context"
	"embed"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

// migrateLock is the advisory lock key that serialises concurrent Migrate calls.
const migrateLock = 7_402_611

// Migrate applies the embedded migrations/NNN_*.sql files not yet recorded in
// schema_migrations, in name order, in one transaction under an advisory lock.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // a no-op after Commit

	s := &step{ctx: ctx, q: tx}
	s.exec(`SELECT pg_advisory_xact_lock($1)`, migrateLock)
	s.exec(`CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY)`)
	files, _ := migrations.ReadDir("migrations") // embedded at build time; cannot fail
	for _, f := range files {
		version, err := strconv.Atoi(strings.SplitN(f.Name(), "_", 2)[0])
		s.fail(err)
		var applied bool
		s.row(`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, []any{version}, &applied)
		if !applied {
			body, _ := migrations.ReadFile("migrations/" + f.Name()) // listed above; cannot fail
			s.exec(string(body))
			s.exec(`INSERT INTO schema_migrations (version) VALUES ($1)`, version)
		}
	}
	if s.err != nil {
		return s.err
	}
	return tx.Commit(ctx)
}
