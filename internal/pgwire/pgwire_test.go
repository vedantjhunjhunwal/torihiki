package pgwire_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/pgwire"
)

func dsn(t *testing.T) string {
	d := os.Getenv("TORIHIKI_TEST_DSN")
	if d == "" {
		t.Skip("TORIHIKI_TEST_DSN not set")
	}
	return d
}

func TestRoundTripTypes(t *testing.T) {
	db, err := sql.Open("pgwire", dsn(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var (
		i   int64
		f   float64
		b   bool
		s   string
		bs  []byte
		ts  time.Time
		nul sql.NullString
	)
	now := time.Date(2026, 11, 28, 9, 30, 15, 123456000, time.UTC)
	err = db.QueryRow(`SELECT $1::bigint, $2::float8, $3::bool, $4::text, $5::bytea, $6::timestamptz, NULL::text`,
		int64(-42), 2.5, true, "メルカリ ｽﾆｰｶｰ 'quote'", []byte{0, 1, 255}, now).Scan(&i, &f, &b, &s, &bs, &ts, &nul)
	if err != nil {
		t.Fatal(err)
	}
	if i != -42 || f != 2.5 || !b || s != "メルカリ ｽﾆｰｶｰ 'quote'" || len(bs) != 3 || bs[2] != 255 || !ts.Equal(now) || nul.Valid {
		t.Fatalf("bad round trip: %v %v %v %q %v %v %v", i, f, b, s, bs, ts, nul)
	}
}

func TestErrorsCarrySQLState(t *testing.T) {
	db, _ := sql.Open("pgwire", dsn(t))
	defer db.Close()
	_, err := db.Exec(`SELECT 1/0`)
	if pgwire.Code(err) != "22012" {
		t.Fatalf("want division_by_zero, got %v", err)
	}
	// the connection must still be usable after an error
	var n int
	if err := db.QueryRow(`SELECT $1::int + 1`, 1).Scan(&n); err != nil || n != 2 {
		t.Fatalf("conn unusable after error: %v %d", err, n)
	}
}

func TestTxRollbackAndIsolation(t *testing.T) {
	db, _ := sql.Open("pgwire", dsn(t))
	defer db.Close()
	db.Exec(`CREATE TEMP TABLE IF NOT EXISTS t (x int)`)
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatal(err)
	}
	var lvl string
	tx.QueryRow(`SHOW transaction_isolation`).Scan(&lvl)
	if lvl != "serializable" {
		t.Fatalf("isolation %q", lvl)
	}
	tx.Rollback()
}

func TestContextCancelDiscardsConn(t *testing.T) {
	db, _ := sql.Open("pgwire", dsn(t))
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := db.ExecContext(ctx, `SELECT pg_sleep(5)`)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Fatalf("want fast deadline error, got %v after %v", err, time.Since(start))
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("pool did not recover: %v", err)
	}
}

func TestConcurrentPool(t *testing.T) {
	db, _ := sql.Open("pgwire", dsn(t))
	defer db.Close()
	db.SetMaxOpenConns(16)
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				var n int64
				if err := db.QueryRow(`SELECT $1::bigint * 2`, int64(g*1000+k)).Scan(&n); err != nil || n != int64(2*(g*1000+k)) {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func BenchmarkQueryRow(b *testing.B) {
	d := os.Getenv("TORIHIKI_TEST_DSN")
	if d == "" {
		b.Skip("TORIHIKI_TEST_DSN not set")
	}
	db, _ := sql.Open("pgwire", d)
	defer db.Close()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var n int64
		if err := db.QueryRow(`SELECT $1::bigint + 1`, int64(i)).Scan(&n); err != nil {
			b.Fatal(err)
		}
	}
}
