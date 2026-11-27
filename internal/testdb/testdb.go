// Package testdb gives each test a fresh, migrated PostgreSQL database.
// Tests are skipped when TORIHIKI_TEST_DSN is not set.
package testdb

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	"github.com/vedantjhunjhunwal/torihiki/internal/db"
)

// New creates database torihiki_t_<random>, migrates it and drops it when the
// test ends. It returns the pool and the DSN of the new database.
func New(t testing.TB) (*sql.DB, string) {
	t.Helper()
	admin := os.Getenv("TORIHIKI_TEST_DSN")
	if admin == "" {
		t.Skip("TORIHIKI_TEST_DSN not set; see README for running tests against Postgres")
	}
	ctx := context.Background()
	a, err := db.Open(ctx, admin, 2)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 6)
	rand.Read(b)
	name := "torihiki_t_" + hex.EncodeToString(b)
	if _, err := a.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	dsn := u.String()
	d, err := db.Open(ctx, dsn, 64)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, d); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		d.Close()
		a.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`)
		a.Close()
	})
	return d, dsn
}
