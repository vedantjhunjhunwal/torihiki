package search_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/search"
	"github.com/vedantjhunjhunwal/torihiki/internal/testdb"
)

func event(id int64, version int, title string) string {
	return fmt.Sprintf(`{"id":%d,"version":%d,"title":%q,"status":"on_sale","category":"c","price":1000,"created_at":"2026-11-28T00:00:00Z"}`, id, version, title)
}

func insert(t *testing.T, tx interface {
	QueryRow(string, ...any) *sql.Row
}, payload string) int64 {
	var id int64
	if err := tx.QueryRow(`INSERT INTO outbox (topic, aggregate_id, payload) VALUES ('item.upserted', 0, $1) RETURNING id`, payload).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// A smaller outbox id can commit after a larger one. The tailer must not move
// its cursor past the in-flight id, and must skip ids that never commit.
func TestTailerHandlesOutOfOrderCommitsAndRollbacks(t *testing.T) {
	d, _ := testdb.New(t)
	ctx := context.Background()
	ix := search.NewIndex()
	tl := &search.Tailer{DB: d, Index: ix, GapTimeout: 80 * time.Millisecond}

	slow, _ := d.Begin()
	slowID := insert(t, slow, event(1, 1, "ソニー カメラ"))
	fastID := insert(t, d, event(2, 1, "ナイキ スニーカー"))
	if err := tl.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if ix.Len() != 1 || tl.Cursor >= slowID {
		t.Fatalf("cursor must wait at the in-flight id: len=%d cursor=%d slow=%d", ix.Len(), tl.Cursor, slowID)
	}
	slow.Commit()
	tl.Poll(ctx)
	if ix.Len() != 2 || tl.Cursor != fastID {
		t.Fatalf("after late commit: len=%d cursor=%d want %d", ix.Len(), tl.Cursor, fastID)
	}

	rb, _ := d.Begin()
	insert(t, rb, event(3, 1, "rolled back"))
	rb.Rollback()
	lastID := insert(t, d, event(4, 1, "アディダス ジャケット"))
	tl.Poll(ctx)
	if tl.Cursor == lastID {
		t.Fatal("cursor skipped a fresh gap")
	}
	time.Sleep(100 * time.Millisecond)
	tl.Poll(ctx)
	if tl.Cursor != lastID || ix.Len() != 3 {
		t.Fatalf("old gap should be skipped: cursor=%d want %d len=%d", tl.Cursor, lastID, ix.Len())
	}
	if r := ix.Search(search.Query{Text: "rolled back"}); r.Total != 0 {
		t.Fatal("rolled-back event was indexed")
	}
}
