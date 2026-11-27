package search

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"sync/atomic"
	"time"
)

// Loader fills an index from the items table, then Tailer keeps it current by
// reading item.upserted events from the outbox. Every API replica runs its own
// tailer (the outbox is read, never claimed), so all replicas converge.
func Load(ctx context.Context, d *sql.DB, ix *Index) (maxEvent int64, n int, err error) {
	// Remember the outbox position first: anything committed after this is
	// replayed by the tailer, and Apply ignores versions it already has.
	if err = d.QueryRowContext(ctx, `SELECT COALESCE(max(id), 0) FROM outbox`).Scan(&maxEvent); err != nil {
		return
	}
	var last int64
	for {
		rows, err := d.QueryContext(ctx, `SELECT id, version, title, description, brand, category, price, status, created_at
			FROM items WHERE id > $1 ORDER BY id LIMIT 5000`, last)
		if err != nil {
			return 0, n, err
		}
		got := 0
		for rows.Next() {
			var it Item
			if err := rows.Scan(&it.ID, &it.Version, &it.Title, &it.Description, &it.Brand, &it.Category, &it.Price, &it.Status, &it.CreatedAt); err != nil {
				rows.Close()
				return 0, n, err
			}
			ix.Apply(it)
			last = it.ID
			got++
		}
		rows.Close()
		n += got
		if got < 5000 {
			return maxEvent, n, nil
		}
	}
}

// Tailer follows the outbox by id. Ids are assigned at insert but become
// visible at commit, so a smaller id can appear after a larger one. The
// tailer only advances its cursor over gaps once they are older than
// GapTimeout (by then the gap is a rolled-back transaction); events in the
// window are re-read each poll and applied idempotently by version.
type Tailer struct {
	DB         *sql.DB
	Index      *Index
	Cursor     int64
	Interval   time.Duration
	GapTimeout time.Duration
	Log        *slog.Logger

	Applied atomic.Int64
	gaps    map[int64]time.Time
}

func (t *Tailer) Run(ctx context.Context) {
	if t.Interval == 0 {
		t.Interval = 100 * time.Millisecond
	}
	for {
		if err := t.Poll(ctx); err != nil && ctx.Err() == nil && t.Log != nil {
			t.Log.Warn("search tailer", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(t.Interval):
		}
	}
}

// Poll reads events after the cursor once.
func (t *Tailer) Poll(ctx context.Context) error {
	if t.GapTimeout == 0 {
		t.GapTimeout = 10 * time.Second
	}
	if t.gaps == nil {
		t.gaps = map[int64]time.Time{}
	}
	rows, err := t.DB.QueryContext(ctx, `SELECT id, topic, payload FROM outbox WHERE id > $1 ORDER BY id LIMIT 2000`, t.Cursor)
	if err != nil {
		return err
	}
	type ev struct {
		id      int64
		topic   string
		payload string
	}
	var evs []ev
	for rows.Next() {
		var e ev
		if err := rows.Scan(&e.id, &e.topic, &e.payload); err != nil {
			rows.Close()
			return err
		}
		evs = append(evs, e)
	}
	rows.Close()
	now := time.Now()
	next := t.Cursor + 1
	blocked := false
	for _, e := range evs {
		if e.topic == "item.upserted" {
			var it Item
			if json.Unmarshal([]byte(e.payload), &it) == nil {
				if t.Index.Apply(it) {
					t.Applied.Add(1)
				}
			}
		}
		// advance the cursor over contiguous ids, and over old gaps
		for next < e.id && !blocked {
			first, seen := t.gaps[next]
			if !seen {
				t.gaps[next] = now
				first = now
			}
			if now.Sub(first) < t.GapTimeout {
				blocked = true
				break
			}
			delete(t.gaps, next)
			next++
		}
		if !blocked && next == e.id {
			t.Cursor = e.id
			next++
		}
	}
	return nil
}
