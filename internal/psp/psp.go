// Package psp is a stand-in for an external payment service provider.
//
// It behaves like a real PSP in the ways that matter for correctness: every
// call is idempotent on a caller-supplied key, a charge can be looked up
// later, and the network can fail after the charge was made. Faults can be
// injected to test that the purchase saga never double-charges or loses money.
package psp

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"time"
)

var (
	// ErrDeclined: the card was declined. Final.
	ErrDeclined = errors.New("psp: declined")
	// ErrUnknown: the call may or may not have taken effect (timeout, reset).
	ErrUnknown = errors.New("psp: outcome unknown")
)

// Status of a charge as the PSP reports it.
type Status string

const (
	Captured Status = "captured"
	Refunded Status = "refunded"
	Declined Status = "declined"
	NotFound Status = "not_found"
)

// Faults controls injected failures. All fields are safe for concurrent use.
type Faults struct {
	// LoseResponseEvery: if n > 0, every n-th successful Charge returns
	// ErrUnknown even though the charge was captured (response lost in transit).
	LoseResponseEvery atomic.Int64
	// FailBeforeEvery: if n > 0, every n-th Charge fails with ErrUnknown
	// before doing anything (request lost).
	FailBeforeEvery atomic.Int64
	// DeclineAmount: charges for exactly this amount are declined.
	DeclineAmount atomic.Int64
	// Latency added to each call.
	Latency atomic.Int64 // nanoseconds
	calls   atomic.Int64
}

// Client talks to the PSP. Its state lives in the psp schema so it survives a
// restart of the service, like a real external system would.
type Client struct {
	db     *sql.DB
	Faults *Faults
}

func New(db *sql.DB) *Client { return &Client{db: db, Faults: &Faults{}} }

func (c *Client) delay(ctx context.Context) error {
	if l := c.Faults.Latency.Load(); l > 0 {
		select {
		case <-time.After(time.Duration(l)):
		case <-ctx.Done():
			return ErrUnknown
		}
	}
	return nil
}

// Charge captures amount yen. Repeating a call with the same key returns the
// first outcome and never charges twice.
func (c *Client) Charge(ctx context.Context, key string, amount int) error {
	n := c.Faults.calls.Add(1)
	if k := c.Faults.FailBeforeEvery.Load(); k > 0 && n%k == 0 {
		return ErrUnknown
	}
	if err := c.delay(ctx); err != nil {
		return err
	}
	status := Captured
	if int64(amount) == c.Faults.DeclineAmount.Load() {
		status = Declined
	}
	var got string
	err := c.db.QueryRowContext(ctx, `
		INSERT INTO psp.charges (idempotency_key, amount, status) VALUES ($1, $2, $3)
		ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
		RETURNING status`, key, amount, string(status)).Scan(&got)
	if err != nil {
		return ErrUnknown
	}
	if got == string(Declined) {
		return ErrDeclined
	}
	if k := c.Faults.LoseResponseEvery.Load(); k > 0 && n%k == 0 {
		return ErrUnknown
	}
	return nil
}

// Refund returns a captured charge. Idempotent.
func (c *Client) Refund(ctx context.Context, key string) error {
	if err := c.delay(ctx); err != nil {
		return err
	}
	res, err := c.db.ExecContext(ctx, `UPDATE psp.charges SET status = 'refunded', updated_at = now()
		WHERE idempotency_key = $1 AND status IN ('captured','refunded')`, key)
	if err != nil {
		return ErrUnknown
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errors.New("psp: nothing to refund")
	}
	return nil
}

// CancelIntent makes sure no charge can ever be captured for key from now on
// and returns the final status: Captured if a charge already went through,
// Declined otherwise. Used by the reconciler when it cannot tell whether a
// lost request reached the PSP (like cancelling a payment intent).
func (c *Client) CancelIntent(ctx context.Context, key string) (Status, error) {
	var s string
	err := c.db.QueryRowContext(ctx, `
		WITH ins AS (
			INSERT INTO psp.charges (idempotency_key, amount, status) VALUES ($1, 0, 'declined')
			ON CONFLICT (idempotency_key) DO NOTHING RETURNING status)
		SELECT status FROM ins
		UNION ALL SELECT status FROM psp.charges WHERE idempotency_key = $1
		LIMIT 1`, key).Scan(&s)
	if err != nil {
		return "", ErrUnknown
	}
	if s == string(Declined) {
		return Declined, nil
	}
	return Status(s), nil
}

// Lookup reports what the PSP knows about a key.
func (c *Client) Lookup(ctx context.Context, key string) (Status, error) {
	var s string
	err := c.db.QueryRowContext(ctx, `SELECT status FROM psp.charges WHERE idempotency_key = $1`, key).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return NotFound, nil
	}
	if err != nil {
		return "", ErrUnknown
	}
	return Status(s), nil
}
