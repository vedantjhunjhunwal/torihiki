// Package db opens the database, applies migrations and runs transactions
// with retry on serialization failures and deadlocks.
package db

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"sort"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/pgwire"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Open connects and verifies the database is reachable.
func Open(ctx context.Context, dsn string, maxConns int) (*sql.DB, error) {
	d, err := sql.Open("pgwire", dsn)
	if err != nil {
		return nil, err
	}
	d.SetMaxOpenConns(maxConns)
	d.SetMaxIdleConns(maxConns)
	d.SetConnMaxIdleTime(5 * time.Minute)
	if err := d.PingContext(ctx); err != nil {
		d.Close()
		return nil, fmt.Errorf("db: ping: %w", err)
	}
	return d, nil
}

// Migrate applies embedded migrations in order, each once. An advisory lock
// keeps two replicas starting together from racing.
func Migrate(ctx context.Context, d *sql.DB) error {
	conn, err := d.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(727274)`); err != nil {
		return err
	}
	defer conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock(727274)`)
	if _, err := conn.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, n := range names {
		var exists bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, n).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		body, _ := migrations.ReadFile(n)
		if _, err := conn.ExecContext(ctx, "BEGIN;\n"+string(body)+"\nCOMMIT;"); err != nil {
			conn.ExecContext(context.Background(), "ROLLBACK")
			return fmt.Errorf("db: migration %s: %w", n, err)
		}
		if _, err := conn.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, n); err != nil {
			return err
		}
	}
	return nil
}

// Retryable reports whether err is a serialization failure or deadlock that
// a fresh transaction may succeed on.
func Retryable(err error) bool {
	c := pgwire.Code(err)
	return c == "40001" || c == "40P01"
}

// Tx runs fn in a transaction, retrying up to 5 times on retryable errors
// with jittered backoff. fn must be safe to run more than once.
func Tx(ctx context.Context, d *sql.DB, iso sql.IsolationLevel, fn func(*sql.Tx) error) error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			back := time.Duration(1<<attempt) * time.Millisecond
			select {
			case <-time.After(back + time.Duration(rand.Int64N(int64(back)))):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		err = once(ctx, d, iso, fn)
		if err == nil || !Retryable(err) {
			return err
		}
	}
	return err
}

// TxValue is Tx for a function that returns a value, so callers do not have
// to capture results in outer variables (which retries would overwrite).
func TxValue[T any](ctx context.Context, d *sql.DB, iso sql.IsolationLevel, fn func(*sql.Tx) (T, error)) (T, error) {
	var out T
	err := Tx(ctx, d, iso, func(tx *sql.Tx) error {
		v, err := fn(tx)
		if err != nil {
			return err
		}
		out = v
		return nil
	})
	return out, err
}

func once(ctx context.Context, d *sql.DB, iso sql.IsolationLevel, fn func(*sql.Tx) error) (err error) {
	tx, err := d.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			tx.Rollback()
			panic(p)
		}
		if err != nil {
			tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// ErrNotFound is returned when a row does not exist.
var ErrNotFound = errors.New("not found")
