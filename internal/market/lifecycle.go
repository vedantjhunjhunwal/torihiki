package market

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/vedantjhunjhunwal/torihiki/internal/db"
)

// Ship marks a paid order as shipped. Only the seller may ship.
func (s *Service) Ship(ctx context.Context, sellerID, orderID int64) (Order, error) {
	return db.TxValue(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) (Order, error) {
		o, err := loadOrder(ctx, tx, orderID, true)
		if err != nil {
			return Order{}, err
		}
		if o.SellerID != sellerID {
			if o.BuyerID == sellerID {
				return Order{}, ErrForbidden
			}
			return Order{}, ErrNotFound
		}
		if o.Status != "paid" {
			return Order{}, fmt.Errorf("%w: order is %s, only paid orders can be shipped", ErrConflict, o.Status)
		}
		if _, err = tx.ExecContext(ctx, `UPDATE orders SET status = 'shipped', updated_at = now() WHERE id = $1`, o.ID); err != nil {
			return Order{}, err
		}
		o.Status = "shipped"
		return o, emit(ctx, tx, "order.shipped", o.ID, o)
	})
}

// Receive completes the order when the buyer confirms receipt and rates the
// seller. Escrow is released: the seller gets price minus fee, the platform
// keeps the fee, and the item becomes sold.
func (s *Service) Receive(ctx context.Context, buyerID, orderID int64, rating string) (Order, error) {
	if rating != "good" && rating != "bad" {
		return Order{}, fmt.Errorf("%w: rating must be good or bad", ErrInvalid)
	}
	var o Order
	err := db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		var err error
		if o, err = loadOrder(ctx, tx, orderID, true); err != nil {
			return err
		}
		if o.BuyerID != buyerID {
			if o.SellerID == buyerID {
				return ErrForbidden
			}
			return ErrNotFound
		}
		if o.Status != "shipped" {
			return fmt.Errorf("%w: order is %s, only shipped orders can be received", ErrConflict, o.Status)
		}
		if _, err = tx.ExecContext(ctx, `UPDATE orders SET status = 'completed', buyer_rating = $2, updated_at = now() WHERE id = $1`, o.ID, rating); err != nil {
			return err
		}
		txn := fmt.Sprintf("payout:%d", o.ID)
		if _, err = tx.ExecContext(ctx, `INSERT INTO ledger_entries (txn_id, order_id, account, amount, kind) VALUES
			($1, $2, 'escrow', $3, 'payout'), ($1, $2, $4, $5, 'payout'), ($1, $2, 'platform:fee', $6, 'payout')`,
			txn, o.ID, -int64(o.Price), fmt.Sprintf("seller:%d", o.SellerID), int64(o.Price-o.Fee), int64(o.Fee)); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE items SET status = 'sold', version = version + 1, updated_at = now() WHERE id = $1`, o.ItemID); err != nil {
			return err
		}
		o.Status = "completed"
		if err := emit(ctx, tx, "order.completed", o.ID, o); err != nil {
			return err
		}
		return emitItem(ctx, tx, o.ItemID)
	})
	return o, err
}

// Cancel cancels a paid order before shipment, by buyer or seller. The order,
// refund booking and relisting commit together; the PSP refund itself runs
// from the outbox (order.cancelled), at-least-once and idempotent, so a PSP
// outage can delay a refund but never lose it.
func (s *Service) Cancel(ctx context.Context, userID, orderID int64) (Order, error) {
	var o Order
	err := db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		var err error
		if o, err = loadOrder(ctx, tx, orderID, true); err != nil {
			return err
		}
		if o.BuyerID != userID && o.SellerID != userID {
			return ErrNotFound
		}
		if o.Status != "paid" {
			return fmt.Errorf("%w: order is %s, only paid orders that have not shipped can be cancelled", ErrConflict, o.Status)
		}
		if _, err = tx.ExecContext(ctx, `UPDATE orders SET status = 'cancelled', cancel_reason = 'cancelled_by_user', updated_at = now() WHERE id = $1`, o.ID); err != nil {
			return err
		}
		txn := fmt.Sprintf("refund:%d", o.ID)
		if _, err = tx.ExecContext(ctx, `INSERT INTO ledger_entries (txn_id, order_id, account, amount, kind) VALUES
			($1, $2, 'escrow', $3, 'refund'), ($1, $2, 'psp:clearing', $4, 'refund')`,
			txn, o.ID, -int64(o.Price), int64(o.Price)); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE items SET status = 'on_sale', version = version + 1, updated_at = now()
			WHERE id = $1 AND status = 'trading'`, o.ItemID); err != nil {
			return err
		}
		o.Status = "cancelled"
		if err := emit(ctx, tx, "order.cancelled", o.ID, map[string]any{"order_id": o.ID, "payment_ref": o.PaymentRef}); err != nil {
			return err
		}
		return emitItem(ctx, tx, o.ItemID)
	})
	return o, err
}

// Refunder is the outbox handler that issues PSP refunds for cancelled orders.
type Refunder struct {
	PSP interface {
		Refund(ctx context.Context, key string) error
	}
}

func (r Refunder) Handle(ctx context.Context, topic string, payload []byte) error {
	if topic != "order.cancelled" {
		return nil
	}
	var ev struct {
		PaymentRef string `json:"payment_ref"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil // malformed: nothing a retry can fix
	}
	return r.PSP.Refund(ctx, ev.PaymentRef)
}

// AuditReport is the result of cross-checking every money invariant.
type AuditReport struct {
	OK                    bool  `json:"ok"`
	UnbalancedPostings    int64 `json:"unbalanced_postings"`
	EscrowBalance         int64 `json:"escrow_balance"`
	EscrowExpected        int64 `json:"escrow_expected"`
	OrdersMissingCapture  int64 `json:"paid_orders_missing_capture"`
	OrphanCharges         int64 `json:"psp_charges_without_order"`
	ChargesOnUnpaidOrders int64 `json:"psp_captures_on_unpaid_orders"`
	RefundsInFlight       int64 `json:"refunds_in_flight"`
	TradingWithoutOrder   int64 `json:"trading_items_without_live_order"`
	SoldWithoutCompletion int64 `json:"sold_items_without_completed_order"`
	SellerPayouts         int64 `json:"seller_payouts"`
	PlatformFees          int64 `json:"platform_fees"`
}

// Audit recomputes every invariant from scratch in one snapshot.
func (s *Service) Audit(ctx context.Context) (AuditReport, error) {
	var r AuditReport
	err := db.Tx(ctx, s.DB, sql.LevelRepeatableRead, func(tx *sql.Tx) error {
		qs := []struct {
			dst *int64
			q   string
		}{
			{&r.UnbalancedPostings, `SELECT count(*) FROM (SELECT txn_id FROM ledger_entries GROUP BY txn_id HAVING sum(amount) <> 0) x`},
			{&r.EscrowBalance, `SELECT COALESCE(sum(amount), 0) FROM ledger_entries WHERE account = 'escrow'`},
			{&r.EscrowExpected, `SELECT COALESCE(sum(price), 0) FROM orders WHERE status IN ('paid','shipped')`},
			{&r.OrdersMissingCapture, `SELECT count(*) FROM orders o WHERE status IN ('paid','shipped','completed')
				AND NOT EXISTS (SELECT 1 FROM ledger_entries l WHERE l.txn_id = 'capture:' || o.id)`},
			{&r.OrphanCharges, `SELECT count(*) FROM psp.charges c WHERE c.status <> 'declined'
				AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.payment_ref = c.idempotency_key)`},
			{&r.ChargesOnUnpaidOrders, `SELECT count(*) FROM psp.charges c JOIN orders o ON o.payment_ref = c.idempotency_key
				WHERE c.status = 'captured' AND o.status = 'cancelled'
				AND NOT EXISTS (SELECT 1 FROM ledger_entries l WHERE l.txn_id = 'refund:' || o.id)`},
			{&r.RefundsInFlight, `SELECT count(*) FROM psp.charges c JOIN orders o ON o.payment_ref = c.idempotency_key
				WHERE c.status = 'captured' AND o.status = 'cancelled'
				AND EXISTS (SELECT 1 FROM ledger_entries l WHERE l.txn_id = 'refund:' || o.id)`},
			{&r.TradingWithoutOrder, `SELECT count(*) FROM items i WHERE status = 'trading'
				AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.item_id = i.id AND o.status <> 'cancelled')`},
			{&r.SoldWithoutCompletion, `SELECT count(*) FROM items i WHERE status = 'sold'
				AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.item_id = i.id AND o.status = 'completed')`},
			{&r.SellerPayouts, `SELECT COALESCE(sum(amount), 0) FROM ledger_entries WHERE account LIKE 'seller:%'`},
			{&r.PlatformFees, `SELECT COALESCE(sum(amount), 0) FROM ledger_entries WHERE account = 'platform:fee'`},
		}
		for _, q := range qs {
			if err := tx.QueryRowContext(ctx, q.q).Scan(q.dst); err != nil {
				return err
			}
		}
		return nil
	})
	r.OK = err == nil && r.UnbalancedPostings == 0 && r.EscrowBalance == r.EscrowExpected &&
		r.OrdersMissingCapture == 0 && r.OrphanCharges == 0 && r.ChargesOnUnpaidOrders == 0 &&
		r.TradingWithoutOrder == 0 && r.SoldWithoutCompletion == 0
	return r, err
}

// IsDomain reports whether err is a business error (vs infrastructure).
func IsDomain(err error) bool {
	for _, e := range []error{ErrNotFound, ErrForbidden, ErrConflict, ErrInvalid, ErrKeyReuse, ErrInProgress, ErrPayPending} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}
