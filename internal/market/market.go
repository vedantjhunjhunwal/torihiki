// Package market implements the C2C transaction (取引) flow: listing an item,
// buying it, shipping, receiving with a rating and cancelling, with an escrow
// ledger and exactly-once purchase semantics.
package market

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/vedantjhunjhunwal/torihiki/internal/db"
	"github.com/vedantjhunjhunwal/torihiki/internal/pgwire"
	"github.com/vedantjhunjhunwal/torihiki/internal/psp"
)

// FeePercent is the platform's selling fee, taken from the seller at payout.
const FeePercent = 10

var (
	ErrNotFound    = errors.New("not found")
	ErrForbidden   = errors.New("forbidden")
	ErrConflict    = errors.New("conflict")
	ErrInvalid     = errors.New("invalid")
	ErrKeyReuse    = errors.New("idempotency key reused for a different request")
	ErrInProgress  = errors.New("a request with this idempotency key is in progress")
	ErrPayPending  = errors.New("payment outcome unknown; retry with the same idempotency key")
	ErrUnavailable = errors.New("dependency unavailable")
)

// Item is a listing. Every item is one of a kind.
type Item struct {
	ID          int64     `json:"id"`
	SellerID    int64     `json:"seller_id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Category    string    `json:"category"`
	Brand       string    `json:"brand"`
	Condition   string    `json:"condition"`
	Price       int       `json:"price"`
	Status      string    `json:"status"`
	Version     int       `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
}

// Order is one purchase of one item.
type Order struct {
	ID         int64     `json:"id"`
	ItemID     int64     `json:"item_id"`
	BuyerID    int64     `json:"buyer_id"`
	SellerID   int64     `json:"seller_id"`
	Price      int       `json:"price"`
	Fee        int       `json:"fee"`
	Status     string    `json:"status"`
	PaymentRef string    `json:"-"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Response is a stored, replayable API response for idempotent requests.
type Response struct {
	Status int
	Body   []byte
}

// Payments is the subset of the PSP client the service uses.
type Payments interface {
	Charge(ctx context.Context, key string, amount int) error
	CancelIntent(ctx context.Context, key string) (psp.Status, error)
}

// Service holds the transaction logic.
type Service struct {
	DB  *sql.DB
	PSP Payments
	// IdemLock is how long a request owns its idempotency key before a retry
	// may take over (covers a crashed or hung first attempt).
	IdemLock time.Duration
	// Hook, if set, is called at named points of the purchase saga. Tests use
	// it to simulate a crash between steps.
	Hook func(point string) error
}

func New(d *sql.DB, p Payments) *Service {
	return &Service{DB: d, PSP: p, IdemLock: 30 * time.Second}
}

func (s *Service) hook(p string) error {
	if s.Hook != nil {
		return s.Hook(p)
	}
	return nil
}

// ---- listing ------------------------------------------------------------

var conditions = map[string]bool{"new": true, "like_new": true, "good": true, "fair": true, "poor": true}

// NewItem is the input for ListItem.
type NewItem struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Category    string `json:"category"`
	Brand       string `json:"brand"`
	Condition   string `json:"condition"`
	Price       int    `json:"price"`
}

func (n NewItem) validate() error {
	var errs []string
	t := strings.TrimSpace(n.Title)
	if t == "" || utf8.RuneCountInString(t) > 40 {
		errs = append(errs, "title must be 1-40 characters")
	}
	if utf8.RuneCountInString(n.Description) > 1000 {
		errs = append(errs, "description must be at most 1000 characters")
	}
	if strings.TrimSpace(n.Category) == "" {
		errs = append(errs, "category is required")
	}
	if !conditions[n.Condition] {
		errs = append(errs, "condition must be one of new, like_new, good, fair, poor")
	}
	if n.Price < 300 || n.Price > 9_999_999 {
		errs = append(errs, "price must be between ¥300 and ¥9,999,999")
	}
	if len(errs) > 0 {
		return fmt.Errorf("%w: %s", ErrInvalid, strings.Join(errs, "; "))
	}
	return nil
}

// EnsureUser creates a user with a given id if missing (demo/test helper).
func (s *Service) EnsureUser(ctx context.Context, id int64, name string) error {
	_, err := s.DB.ExecContext(ctx, `INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, id, name)
	if err == nil {
		_, err = s.DB.ExecContext(ctx, `SELECT setval('users_id_seq', GREATEST((SELECT max(id) FROM users), 1))`)
	}
	return err
}

// ListItem puts an item on sale and emits item.upserted in the same transaction.
func (s *Service) ListItem(ctx context.Context, sellerID int64, n NewItem) (Item, error) {
	if err := n.validate(); err != nil {
		return Item{}, err
	}
	var it Item
	err := db.Tx(ctx, s.DB, sql.LevelReadCommitted, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `
			INSERT INTO items (seller_id, title, description, category, brand, condition, price)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			RETURNING id, seller_id, title, description, category, brand, condition, price, status, version, created_at`,
			sellerID, strings.TrimSpace(n.Title), n.Description, n.Category, n.Brand, n.Condition, n.Price).
			Scan(&it.ID, &it.SellerID, &it.Title, &it.Description, &it.Category, &it.Brand, &it.Condition, &it.Price, &it.Status, &it.Version, &it.CreatedAt)
		if err != nil {
			if pgwire.Code(err) == "23503" {
				return fmt.Errorf("%w: unknown seller", ErrInvalid)
			}
			return err
		}
		return emit(ctx, tx, "item.upserted", it.ID, it)
	})
	return it, err
}

// GetItem returns one item.
func (s *Service) GetItem(ctx context.Context, id int64) (Item, error) {
	var it Item
	err := s.DB.QueryRowContext(ctx, `SELECT id, seller_id, title, description, category, brand, condition, price, status, version, created_at
		FROM items WHERE id = $1`, id).
		Scan(&it.ID, &it.SellerID, &it.Title, &it.Description, &it.Category, &it.Brand, &it.Condition, &it.Price, &it.Status, &it.Version, &it.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return it, ErrNotFound
	}
	return it, err
}

// GetOrder returns an order visible to its buyer or seller.
func (s *Service) GetOrder(ctx context.Context, userID, id int64) (Order, error) {
	o, err := loadOrder(ctx, s.DB, id, false)
	if err != nil {
		return o, err
	}
	if o.BuyerID != userID && o.SellerID != userID {
		return Order{}, ErrNotFound // do not reveal other people's orders
	}
	return o, nil
}

type querier interface {
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
}

func loadOrder(ctx context.Context, q querier, id int64, forUpdate bool) (Order, error) {
	var o Order
	stmt := `SELECT id, item_id, buyer_id, seller_id, price, fee, status, payment_ref, created_at, updated_at FROM orders WHERE id = $1`
	if forUpdate {
		stmt += ` FOR UPDATE`
	}
	err := q.QueryRowContext(ctx, stmt, id).
		Scan(&o.ID, &o.ItemID, &o.BuyerID, &o.SellerID, &o.Price, &o.Fee, &o.Status, &o.PaymentRef, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return o, ErrNotFound
	}
	return o, err
}

// emit writes a domain event to the outbox inside the caller's transaction.
func emit(ctx context.Context, tx *sql.Tx, topic string, aggID int64, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox (topic, aggregate_id, payload) VALUES ($1, $2, $3)`, topic, aggID, string(b))
	return err
}

// emitItem re-reads the item inside tx and emits its full current state, so
// consumers can apply events by version without ordering assumptions.
func emitItem(ctx context.Context, tx *sql.Tx, itemID int64) error {
	var it Item
	err := tx.QueryRowContext(ctx, `SELECT id, seller_id, title, description, category, brand, condition, price, status, version, created_at
		FROM items WHERE id = $1`, itemID).
		Scan(&it.ID, &it.SellerID, &it.Title, &it.Description, &it.Category, &it.Brand, &it.Condition, &it.Price, &it.Status, &it.Version, &it.CreatedAt)
	if err != nil {
		return err
	}
	return emit(ctx, tx, "item.upserted", it.ID, it)
}

func newPaymentRef() string {
	b := make([]byte, 12)
	rand.Read(b)
	return "pi_" + hex.EncodeToString(b)
}

func jsonBody(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func errBody(code, msg string) []byte {
	return jsonBody(map[string]string{"error": code, "message": msg})
}

func hashRequest(parts ...any) string {
	h := sha256.Sum256([]byte(fmt.Sprint(parts...)))
	return hex.EncodeToString(h[:])
}
