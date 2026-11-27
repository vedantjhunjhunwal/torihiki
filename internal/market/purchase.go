package market

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/db"
	"github.com/vedantjhunjhunwal/torihiki/internal/par"
	"github.com/vedantjhunjhunwal/torihiki/internal/psp"
)

// Purchase buys a one-of-a-kind item, exactly once per (buyer, idempotency key).
//
// It is a three-step saga with a recovery point stored on the idempotency key,
// because the payment call cannot be inside a database transaction:
//
//  1. claim the key            (tx)  — or replay the stored response
//  2. reserve item + order     (tx)  — conditional UPDATE: one winner per item
//  3. charge, then finalise    (PSP call, then tx)
//
// If the PSP outcome is unknown the key is released with its recovery point
// kept, and ErrPayPending is returned: a retry with the same key re-sends the
// charge with the same PSP idempotency key, so the buyer is never charged
// twice. If the buyer never retries, Reconcile settles the order.
func (s *Service) Purchase(ctx context.Context, buyerID, itemID int64, key string) (resp Response, replayed bool, err error) {
	if len(key) < 8 || len(key) > 100 {
		return Response{}, false, fmt.Errorf("%w: Idempotency-Key header must be 8-100 characters", ErrInvalid)
	}
	reqHash := hashRequest("purchase", itemID)

	point, orderID, stored, err := s.claimKey(ctx, buyerID, key, reqHash)
	if err != nil {
		return Response{}, false, err
	}
	if stored != nil {
		return *stored, true, nil
	}

	if point == "started" {
		r, oid, err := s.reserve(ctx, buyerID, itemID, key)
		if err != nil {
			s.releaseKey(buyerID, key)
			return Response{}, false, err
		}
		if r != nil { // final business outcome (sold out, not found, own item)
			return *r, false, nil
		}
		orderID = oid
		if err := s.hook("after_reserve"); err != nil {
			return Response{}, false, err
		}
	}
	return s.payAndFinalise(ctx, buyerID, key, orderID)
}

// claimKey inserts or locks the idempotency key. It returns the recovery
// point and order id to resume from, or a stored response to replay.
func (s *Service) claimKey(ctx context.Context, userID int64, key, reqHash string) (point string, orderID int64, stored *Response, err error) {
	err = db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		point, orderID, stored = "", 0, nil
		var inserted string
		e := tx.QueryRowContext(ctx, `
			INSERT INTO idempotency_keys (user_id, key, request_hash, locked_until)
			VALUES ($1, $2, $3, now() + $4 * interval '1 millisecond')
			ON CONFLICT (user_id, key) DO NOTHING
			RETURNING recovery_point`, userID, key, reqHash, s.IdemLock.Milliseconds()).Scan(&inserted)
		if e == nil {
			point = inserted
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		var (
			hash      string
			oid       sql.NullInt64
			code      sql.NullInt64
			body      sql.NullString
			lockedNow bool
		)
		e = tx.QueryRowContext(ctx, `
			SELECT request_hash, recovery_point, order_id, status_code, response,
			       COALESCE(locked_until > now(), false)
			FROM idempotency_keys WHERE user_id = $1 AND key = $2 FOR UPDATE`, userID, key).
			Scan(&hash, &point, &oid, &code, &body, &lockedNow)
		if e != nil {
			return e
		}
		if hash != reqHash {
			return ErrKeyReuse
		}
		if code.Valid {
			stored = &Response{Status: int(code.Int64), Body: []byte(body.String)}
			return nil
		}
		if lockedNow {
			return ErrInProgress
		}
		orderID = oid.Int64
		_, e = tx.ExecContext(ctx, `UPDATE idempotency_keys SET locked_until = now() + $3 * interval '1 millisecond'
			WHERE user_id = $1 AND key = $2`, userID, key, s.IdemLock.Milliseconds())
		return e
	})
	return
}

func (s *Service) releaseKey(userID int64, key string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.DB.ExecContext(ctx, `UPDATE idempotency_keys SET locked_until = NULL WHERE user_id = $1 AND key = $2 AND status_code IS NULL`, userID, key)
}

func finishKey(ctx context.Context, tx *sql.Tx, userID int64, key string, r Response) error {
	_, err := tx.ExecContext(ctx, `UPDATE idempotency_keys
		SET status_code = $3, response = $4, recovery_point = 'finished', locked_until = NULL
		WHERE user_id = $1 AND key = $2`, userID, key, r.Status, string(r.Body))
	return err
}

// reserve atomically takes the item off sale and creates a pending order.
// Exactly one concurrent buyer can win: the UPDATE only matches while the item
// is on_sale, and Postgres re-checks that predicate after a row lock wait.
func (s *Service) reserve(ctx context.Context, buyerID, itemID int64, key string) (*Response, int64, error) {
	var (
		final   *Response
		orderID int64
	)
	err := db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		final, orderID = nil, 0
		var sellerID int64
		var price int
		err := tx.QueryRowContext(ctx, `
			UPDATE items SET status = 'trading', version = version + 1, updated_at = now()
			WHERE id = $1 AND status = 'on_sale' AND seller_id <> $2
			RETURNING seller_id, price`, itemID, buyerID).Scan(&sellerID, &price)
		if errors.Is(err, sql.ErrNoRows) {
			r := s.whyNotForSale(ctx, tx, buyerID, itemID)
			final = &r
			return finishKey(ctx, tx, buyerID, key, r)
		}
		if err != nil {
			return err
		}
		fee := price * FeePercent / 100
		if err := tx.QueryRowContext(ctx, `
			INSERT INTO orders (item_id, buyer_id, seller_id, price, fee, status, payment_ref)
			VALUES ($1, $2, $3, $4, $5, 'pending_payment', $6) RETURNING id`,
			itemID, buyerID, sellerID, price, fee, newPaymentRef()).Scan(&orderID); err != nil {
			return err
		}
		if err := emitItem(ctx, tx, itemID); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE idempotency_keys SET recovery_point = 'order_created', order_id = $3
			WHERE user_id = $1 AND key = $2`, buyerID, key, orderID)
		return err
	})
	return final, orderID, err
}

func (s *Service) whyNotForSale(ctx context.Context, tx *sql.Tx, buyerID, itemID int64) Response {
	var status string
	var seller int64
	err := tx.QueryRowContext(ctx, `SELECT status, seller_id FROM items WHERE id = $1`, itemID).Scan(&status, &seller)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return Response{http.StatusNotFound, errBody("item_not_found", "item does not exist")}
	case err == nil && seller == buyerID:
		return Response{http.StatusForbidden, errBody("own_item", "you cannot buy your own item")}
	default:
		return Response{http.StatusConflict, errBody("sold_out", "item is no longer on sale")}
	}
}

// payAndFinalise charges the buyer for the order and records the outcome.
func (s *Service) payAndFinalise(ctx context.Context, buyerID int64, key string, orderID int64) (Response, bool, error) {
	o, err := loadOrder(ctx, s.DB, orderID, false)
	if err != nil {
		s.releaseKey(buyerID, key)
		return Response{}, false, err
	}
	if o.Status == "pending_payment" {
		perr := s.PSP.Charge(ctx, o.PaymentRef, o.Price)
		if err := s.hook("after_charge"); err != nil {
			return Response{}, false, err
		}
		switch {
		case perr == nil:
			o, err = s.markPaid(ctx, o.ID)
		case errors.Is(perr, psp.ErrDeclined):
			o, err = s.cancelPending(ctx, o.ID, "payment_declined")
		default:
			s.releaseKey(buyerID, key)
			return Response{}, false, ErrPayPending
		}
		if err != nil {
			s.releaseKey(buyerID, key)
			return Response{}, false, err
		}
	}
	// The order is settled (possibly by the reconciler meanwhile). Store the
	// outcome on the key so every later retry replays it.
	r := outcome(o)
	err = db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		return finishKey(ctx, tx, buyerID, key, r)
	})
	if err != nil {
		s.releaseKey(buyerID, key)
		return Response{}, false, err
	}
	return r, false, nil
}

func outcome(o Order) Response {
	if o.Status == "cancelled" {
		return Response{http.StatusPaymentRequired, errBody("payment_failed", "payment was not completed; the item is back on sale")}
	}
	return Response{http.StatusCreated, jsonBody(o)}
}

// markPaid moves a pending order to paid and books the capture into escrow.
// Safe to call more than once: only the first call changes anything.
func (s *Service) markPaid(ctx context.Context, orderID int64) (Order, error) {
	var o Order
	err := db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		var err error
		if o, err = loadOrder(ctx, tx, orderID, true); err != nil {
			return err
		}
		if o.Status != "pending_payment" {
			return nil
		}
		if _, err = tx.ExecContext(ctx, `UPDATE orders SET status = 'paid', updated_at = now() WHERE id = $1`, o.ID); err != nil {
			return err
		}
		txn := fmt.Sprintf("capture:%d", o.ID)
		if _, err = tx.ExecContext(ctx, `INSERT INTO ledger_entries (txn_id, order_id, account, amount, kind) VALUES
			($1, $2, 'psp:clearing', $3, 'capture'), ($1, $2, 'escrow', $4, 'capture')`,
			txn, o.ID, -int64(o.Price), int64(o.Price)); err != nil {
			return err
		}
		o.Status = "paid"
		return emit(ctx, tx, "order.paid", o.ID, o)
	})
	return o, err
}

// cancelPending cancels an unpaid order and puts the item back on sale.
func (s *Service) cancelPending(ctx context.Context, orderID int64, reason string) (Order, error) {
	var o Order
	err := db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		var err error
		if o, err = loadOrder(ctx, tx, orderID, true); err != nil {
			return err
		}
		if o.Status != "pending_payment" {
			return nil
		}
		if _, err = tx.ExecContext(ctx, `UPDATE orders SET status = 'cancelled', cancel_reason = $2, updated_at = now() WHERE id = $1`, o.ID, reason); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE items SET status = 'on_sale', version = version + 1, updated_at = now()
			WHERE id = $1 AND status = 'trading'`, o.ItemID); err != nil {
			return err
		}
		o.Status = "cancelled"
		return emitItem(ctx, tx, o.ItemID)
	})
	return o, err
}

// Reconcile settles purchases whose payment outcome is still unknown after
// olderThan (the buyer gave up retrying, or the process crashed mid-saga).
// It first makes sure the PSP can no longer capture, then follows the PSP.
func (s *Service) Reconcile(ctx context.Context, olderThan time.Duration) (paid, cancelled int, err error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT id, payment_ref FROM orders
		WHERE status = 'pending_payment' AND created_at < now() - $1 * interval '1 millisecond'
		ORDER BY id LIMIT 500`, olderThan.Milliseconds())
	if err != nil {
		return 0, 0, err
	}
	type pending struct {
		id  int64
		ref string
	}
	var todo []pending
	for rows.Next() {
		var p pending
		if err := rows.Scan(&p.id, &p.ref); err != nil {
			rows.Close()
			return 0, 0, err
		}
		todo = append(todo, p)
	}
	rows.Close()
	// Each order is independent (its own row lock and PSP key), so settle them
	// concurrently; the bound keeps PSP calls and DB connections in check.
	results, errs := par.Map(ctx, todo, 8, func(ctx context.Context, p pending) (string, error) {
		st, err := s.PSP.CancelIntent(ctx, p.ref)
		if err != nil {
			return "", err // try again next round
		}
		if st == psp.Captured {
			_, err = s.markPaid(ctx, p.id)
			return "paid", err
		}
		_, err = s.cancelPending(ctx, p.id, "payment_timeout")
		return "cancelled", err
	})
	for i, r := range results {
		switch {
		case errs[i] != nil:
		case r == "paid":
			paid++
		case r == "cancelled":
			cancelled++
		}
	}
	return paid, cancelled, nil
}
