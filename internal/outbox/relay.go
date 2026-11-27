// Package outbox relays events written by the transactional outbox to
// in-process consumers, at least once, in id order per batch.
package outbox

import (
	"context"
	"database/sql"
	"log/slog"
	"sync/atomic"
	"time"
)

// Handler consumes one event. It must be idempotent: after a crash or a failed
// sibling handler the same event is delivered again.
type Handler interface {
	Handle(ctx context.Context, topic string, payload []byte) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, topic string, payload []byte) error

func (f HandlerFunc) Handle(ctx context.Context, t string, p []byte) error { return f(ctx, t, p) }

// Relay polls the outbox. Several replicas can run it: FOR UPDATE SKIP LOCKED
// hands each unpublished row to one relay at a time.
type Relay struct {
	DB       *sql.DB
	Handlers []Handler
	Batch    int
	Interval time.Duration
	Log      *slog.Logger

	Delivered atomic.Int64
	Failed    atomic.Int64
	LagMillis atomic.Int64 // age of the oldest unpublished event at last poll
}

// Run polls until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	if r.Interval == 0 {
		r.Interval = 50 * time.Millisecond
	}
	backoff := r.Interval
	for {
		n, err := r.Once(ctx)
		if err != nil && ctx.Err() == nil && r.Log != nil {
			r.Log.Warn("outbox relay", "err", err)
		}
		wait := r.Interval
		if err != nil {
			backoff = min(backoff*2, 5*time.Second)
			wait = backoff
		} else {
			backoff = r.Interval
			if n == r.Batch {
				wait = 0 // more waiting, keep draining
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// Once delivers one batch and returns how many events were published. An
// event whose handlers fail stays unpublished, and so does everything after
// it in the batch, which keeps per-batch delivery in order.
func (r *Relay) Once(ctx context.Context) (int, error) {
	if r.Batch <= 0 {
		r.Batch = 200
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id, topic, payload, created_at FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.Batch)
	if err != nil {
		return 0, err
	}
	type ev struct {
		id      int64
		topic   string
		payload string
		at      time.Time
	}
	var evs []ev
	for rows.Next() {
		var e ev
		if err := rows.Scan(&e.id, &e.topic, &e.payload, &e.at); err != nil {
			rows.Close()
			return 0, err
		}
		evs = append(evs, e)
	}
	rows.Close()
	if len(evs) == 0 {
		r.LagMillis.Store(0)
		return 0, tx.Commit()
	}
	r.LagMillis.Store(time.Since(evs[0].at).Milliseconds())
	var done []int64
	var herr error
outer:
	for _, e := range evs {
		for _, h := range r.Handlers {
			if err := h.Handle(ctx, e.topic, []byte(e.payload)); err != nil {
				r.Failed.Add(1)
				herr = err
				break outer
			}
		}
		done = append(done, e.id)
	}
	if len(done) > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY (string_to_array($1, ',')::bigint[])`,
			joinIDs(done)); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	r.Delivered.Add(int64(len(done)))
	return len(done), herr
}

func joinIDs(ids []int64) string {
	b := make([]byte, 0, len(ids)*8)
	for i, id := range ids {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendInt(b, id)
	}
	return string(b)
}

func appendInt(b []byte, n int64) []byte {
	if n == 0 {
		return append(b, '0')
	}
	var tmp [20]byte
	i := len(tmp)
	for n > 0 {
		i--
		tmp[i] = byte('0' + n%10)
		n /= 10
	}
	return append(b, tmp[i:]...)
}
