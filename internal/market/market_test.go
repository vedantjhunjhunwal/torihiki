package market_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/market"
	"github.com/vedantjhunjhunwal/torihiki/internal/outbox"
	"github.com/vedantjhunjhunwal/torihiki/internal/psp"
	"github.com/vedantjhunjhunwal/torihiki/internal/testdb"
)

type env struct {
	db  *sql.DB
	psp *psp.Client
	svc *market.Service
}

func setup(t *testing.T, users int) *env {
	t.Helper()
	d, _ := testdb.New(t)
	p := psp.New(d)
	s := market.New(d, p)
	ctx := context.Background()
	for i := 1; i <= users; i++ {
		if err := s.EnsureUser(ctx, int64(i), fmt.Sprintf("user%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	return &env{db: d, psp: p, svc: s}
}

func (e *env) list(t *testing.T, seller int64, price int) market.Item {
	t.Helper()
	it, err := e.svc.ListItem(context.Background(), seller, market.NewItem{
		Title: "ナイキ エアマックス 27cm", Category: "スニーカー", Brand: "NIKE", Condition: "good", Price: price})
	if err != nil {
		t.Fatal(err)
	}
	return it
}

func (e *env) audit(t *testing.T) market.AuditReport {
	t.Helper()
	r, err := e.svc.Audit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK {
		b, _ := json.MarshalIndent(r, "", "  ")
		t.Fatalf("audit failed:\n%s", b)
	}
	return r
}

func (e *env) count(t *testing.T, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := e.db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func key(i int) string { return fmt.Sprintf("idem-key-%06d", i) }

func TestListItemValidation(t *testing.T) {
	e := setup(t, 1)
	_, err := e.svc.ListItem(context.Background(), 1, market.NewItem{Title: "", Category: "", Condition: "mint", Price: 299})
	if !errors.Is(err, market.ErrInvalid) {
		t.Fatalf("want ErrInvalid, got %v", err)
	}
	_, err = e.svc.ListItem(context.Background(), 999, market.NewItem{Title: "x", Category: "c", Condition: "new", Price: 300})
	if !errors.Is(err, market.ErrInvalid) {
		t.Fatalf("unknown seller: want ErrInvalid, got %v", err)
	}
}

// 200 buyers press "buy" on the same one-of-a-kind item at the same moment.
func TestConcurrentBuyersExactlyOneWins(t *testing.T) {
	const buyers = 200
	e := setup(t, buyers+1)
	it := e.list(t, buyers+1, 4800)
	var won, soldOut atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for b := 1; b <= buyers; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			<-start
			r, _, err := e.svc.Purchase(context.Background(), int64(b), it.ID, key(b))
			if err != nil {
				t.Errorf("buyer %d: %v", b, err)
				return
			}
			switch r.Status {
			case http.StatusCreated:
				won.Add(1)
			case http.StatusConflict:
				soldOut.Add(1)
			default:
				t.Errorf("buyer %d: status %d %s", b, r.Status, r.Body)
			}
		}(b)
	}
	close(start)
	wg.Wait()
	if won.Load() != 1 || soldOut.Load() != buyers-1 {
		t.Fatalf("won=%d soldOut=%d", won.Load(), soldOut.Load())
	}
	if n := e.count(t, `SELECT count(*) FROM psp.charges`); n != 1 {
		t.Fatalf("want exactly 1 charge, got %d", n)
	}
	e.audit(t)
}

func TestRetryReplaysStoredResponse(t *testing.T) {
	e := setup(t, 2)
	it := e.list(t, 2, 1000)
	ctx := context.Background()
	r1, rep1, err := e.svc.Purchase(ctx, 1, it.ID, key(1))
	if err != nil || r1.Status != 201 || rep1 {
		t.Fatalf("first: %v %d %v", err, r1.Status, rep1)
	}
	r2, rep2, err := e.svc.Purchase(ctx, 1, it.ID, key(1))
	if err != nil || !rep2 || string(r2.Body) != string(r1.Body) || r2.Status != 201 {
		t.Fatalf("retry should replay: %v %v %s", err, rep2, r2.Body)
	}
	// same key, different item: refuse rather than silently replay
	other := e.list(t, 2, 1000)
	if _, _, err := e.svc.Purchase(ctx, 1, other.ID, key(1)); !errors.Is(err, market.ErrKeyReuse) {
		t.Fatalf("want ErrKeyReuse, got %v", err)
	}
	if _, _, err := e.svc.Purchase(ctx, 1, other.ID, "short"); !errors.Is(err, market.ErrInvalid) {
		t.Fatalf("short key: want ErrInvalid, got %v", err)
	}
}

func TestOwnItemAndMissingItem(t *testing.T) {
	e := setup(t, 2)
	it := e.list(t, 1, 1000)
	r, _, _ := e.svc.Purchase(context.Background(), 1, it.ID, key(1))
	if r.Status != http.StatusForbidden {
		t.Fatalf("own item: %d", r.Status)
	}
	r, _, _ = e.svc.Purchase(context.Background(), 2, 424242, key(2))
	if r.Status != http.StatusNotFound {
		t.Fatalf("missing item: %d", r.Status)
	}
}

// The PSP charges the card but the response is lost. The client retries with
// the same key; the buyer must be charged exactly once.
func TestLostPSPResponseChargesOnce(t *testing.T) {
	e := setup(t, 2)
	it := e.list(t, 2, 2500)
	ctx := context.Background()
	e.psp.Faults.LoseResponseEvery.Store(1)
	_, _, err := e.svc.Purchase(ctx, 1, it.ID, key(1))
	if !errors.Is(err, market.ErrPayPending) {
		t.Fatalf("want ErrPayPending, got %v", err)
	}
	e.psp.Faults.LoseResponseEvery.Store(0)
	r, _, err := e.svc.Purchase(ctx, 1, it.ID, key(1))
	if err != nil || r.Status != 201 {
		t.Fatalf("retry: %v %d %s", err, r.Status, r.Body)
	}
	if n := e.count(t, `SELECT count(*) FROM psp.charges WHERE status = 'captured'`); n != 1 {
		t.Fatalf("charges=%d", n)
	}
	if n := e.count(t, `SELECT count(*) FROM ledger_entries WHERE kind = 'capture'`); n != 2 {
		t.Fatalf("capture legs=%d", n)
	}
	e.audit(t)
}

// The process dies right after the PSP charged the card. A retry after the
// key's lock expires resumes the saga from its recovery point.
func TestCrashAfterChargeResumesOnRetry(t *testing.T) {
	e := setup(t, 2)
	it := e.list(t, 2, 3000)
	ctx := context.Background()
	e.svc.IdemLock = 50 * time.Millisecond
	crash := errors.New("simulated crash")
	e.svc.Hook = func(p string) error {
		if p == "after_charge" {
			return crash
		}
		return nil
	}
	if _, _, err := e.svc.Purchase(ctx, 1, it.ID, key(1)); !errors.Is(err, crash) {
		t.Fatalf("want crash, got %v", err)
	}
	e.svc.Hook = nil
	if _, _, err := e.svc.Purchase(ctx, 1, it.ID, key(1)); !errors.Is(err, market.ErrInProgress) {
		t.Fatalf("while locked: want ErrInProgress, got %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	r, _, err := e.svc.Purchase(ctx, 1, it.ID, key(1))
	if err != nil || r.Status != 201 {
		t.Fatalf("resume: %v %d", err, r.Status)
	}
	if n := e.count(t, `SELECT count(*) FROM psp.charges`); n != 1 {
		t.Fatalf("charges=%d", n)
	}
	e.audit(t)
}

// Buyers who never come back: the reconciler settles each order the way the
// PSP saw it, and makes sure a late charge can no longer go through.
func TestReconcilerSettlesAbandonedPurchases(t *testing.T) {
	e := setup(t, 3)
	ctx := context.Background()
	e.svc.IdemLock = 30 * time.Millisecond
	charged := e.list(t, 3, 5000)
	notCharged := e.list(t, 3, 6000)
	crashAt := ""
	e.svc.Hook = func(p string) error {
		if p == crashAt {
			return errors.New("crash")
		}
		return nil
	}
	crashAt = "after_charge"
	e.svc.Purchase(ctx, 1, charged.ID, key(1))
	crashAt = "after_reserve"
	e.svc.Purchase(ctx, 2, notCharged.ID, key(2))
	e.svc.Hook = nil

	paid, cancelled, err := e.svc.Reconcile(ctx, 0)
	if err != nil || paid != 1 || cancelled != 1 {
		t.Fatalf("paid=%d cancelled=%d err=%v", paid, cancelled, err)
	}
	if it, _ := e.svc.GetItem(ctx, notCharged.ID); it.Status != "on_sale" {
		t.Fatalf("uncharged item should be relisted, is %s", it.Status)
	}
	// a delayed charge request for the cancelled order must now be refused
	var ref string
	e.db.QueryRow(`SELECT payment_ref FROM orders WHERE item_id = $1`, notCharged.ID).Scan(&ref)
	if err := e.psp.Charge(ctx, ref, 6000); !errors.Is(err, psp.ErrDeclined) {
		t.Fatalf("late charge should be declined, got %v", err)
	}
	// the buyers' retries now replay the settled outcome
	time.Sleep(40 * time.Millisecond) // the crashed attempts' key locks expire
	r1, _, err1 := e.svc.Purchase(ctx, 1, charged.ID, key(1))
	r2, _, err2 := e.svc.Purchase(ctx, 2, notCharged.ID, key(2))
	if err1 != nil || err2 != nil || r1.Status != 201 || r2.Status != http.StatusPaymentRequired {
		t.Fatalf("after reconcile: %v %d / %v %d", err1, r1.Status, err2, r2.Status)
	}
	e.audit(t)
}

func TestDeclinedCardRelistsItem(t *testing.T) {
	e := setup(t, 3)
	ctx := context.Background()
	it := e.list(t, 3, 7777)
	e.psp.Faults.DeclineAmount.Store(7777)
	r, _, err := e.svc.Purchase(ctx, 1, it.ID, key(1))
	if err != nil || r.Status != http.StatusPaymentRequired {
		t.Fatalf("%v %d", err, r.Status)
	}
	e.psp.Faults.DeclineAmount.Store(0)
	r, _, err = e.svc.Purchase(ctx, 2, it.ID, key(2))
	if err != nil || r.Status != 201 {
		t.Fatalf("second buyer: %v %d %s", err, r.Status, r.Body)
	}
	e.audit(t)
}

func TestFullTransactionPaysSellerMinusFee(t *testing.T) {
	e := setup(t, 2)
	ctx := context.Background()
	it := e.list(t, 2, 12345)
	r, _, _ := e.svc.Purchase(ctx, 1, it.ID, key(1))
	var o market.Order
	json.Unmarshal(r.Body, &o)
	if _, err := e.svc.Receive(ctx, 1, o.ID, "good"); !errors.Is(err, market.ErrConflict) {
		t.Fatalf("receive before ship: %v", err)
	}
	if _, err := e.svc.Ship(ctx, 1, o.ID); !errors.Is(err, market.ErrForbidden) {
		t.Fatalf("buyer ships: %v", err)
	}
	if _, err := e.svc.Ship(ctx, 2, o.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Cancel(ctx, 1, o.ID); !errors.Is(err, market.ErrConflict) {
		t.Fatalf("cancel after ship: %v", err)
	}
	if _, err := e.svc.Receive(ctx, 1, o.ID, "good"); err != nil {
		t.Fatal(err)
	}
	rep := e.audit(t)
	if rep.SellerPayouts != 12345-1234 || rep.PlatformFees != 1234 || rep.EscrowBalance != 0 {
		t.Fatalf("payouts=%d fees=%d escrow=%d", rep.SellerPayouts, rep.PlatformFees, rep.EscrowBalance)
	}
	if it, _ := e.svc.GetItem(ctx, it.ID); it.Status != "sold" {
		t.Fatalf("item %s", it.Status)
	}
	if _, err := e.svc.GetOrder(ctx, 99, o.ID); !errors.Is(err, market.ErrNotFound) {
		t.Fatalf("stranger can see order: %v", err)
	}
}

func TestCancelRefundsThroughOutboxOnce(t *testing.T) {
	e := setup(t, 2)
	ctx := context.Background()
	it := e.list(t, 2, 9000)
	r, _, _ := e.svc.Purchase(ctx, 1, it.ID, key(1))
	var o market.Order
	json.Unmarshal(r.Body, &o)
	if _, err := e.svc.Cancel(ctx, 2, o.ID); err != nil {
		t.Fatal(err)
	}
	rep := e.audit(t)
	if rep.RefundsInFlight != 1 {
		t.Fatalf("refund should be in flight, got %d", rep.RefundsInFlight)
	}
	// first relay attempt hits a PSP outage, then succeeds; delivering twice is harmless
	fail := true
	flaky := outbox.HandlerFunc(func(ctx context.Context, topic string, p []byte) error {
		if topic == "order.cancelled" && fail {
			fail = false
			return errors.New("psp down")
		}
		return market.Refunder{PSP: e.psp}.Handle(ctx, topic, p)
	})
	relay := &outbox.Relay{DB: e.db, Handlers: []outbox.Handler{flaky}}
	if _, err := relay.Once(ctx); err == nil {
		t.Fatal("expected first relay to report the outage")
	}
	for i := 0; i < 3; i++ {
		if _, err := relay.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
	market.Refunder{PSP: e.psp}.Handle(ctx, "order.cancelled", []byte(`{"payment_ref":"`+paymentRef(t, e, o.ID)+`"}`))
	if n := e.count(t, `SELECT count(*) FROM psp.charges WHERE status = 'refunded'`); n != 1 {
		t.Fatalf("refunded=%d", n)
	}
	if rep := e.audit(t); rep.RefundsInFlight != 0 || rep.EscrowBalance != 0 {
		t.Fatalf("after refund: %+v", rep)
	}
	// relisted and buyable again
	r, _, _ = e.svc.Purchase(ctx, 1, it.ID, key(2))
	if r.Status != 201 {
		t.Fatalf("rebuy: %d %s", r.Status, r.Body)
	}
}

func paymentRef(t *testing.T, e *env, orderID int64) string {
	var ref string
	if err := e.db.QueryRow(`SELECT payment_ref FROM orders WHERE id = $1`, orderID).Scan(&ref); err != nil {
		t.Fatal(err)
	}
	return ref
}

// Chaos: many buyers and items, injected PSP faults, simulated crashes and
// client retries in random order. Afterwards every money invariant must hold,
// no item is sold twice and no buyer is charged twice.
func TestChaosInvariantsHold(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test")
	}
	const buyers, items, rounds = 40, 60, 4
	e := setup(t, buyers+5)
	ctx := context.Background()
	e.svc.IdemLock = 20 * time.Millisecond
	var ids []int64
	for i := 0; i < items; i++ {
		ids = append(ids, e.list(t, int64(buyers+1+i%5), 300+i*100).ID)
	}
	e.psp.Faults.LoseResponseEvery.Store(7)
	e.psp.Faults.FailBeforeEvery.Store(11)
	e.psp.Faults.DeclineAmount.Store(int64(300 + 13*100))
	var crashes atomic.Int64
	e.svc.Hook = func(p string) error {
		if rand.IntN(15) == 0 {
			crashes.Add(1)
			return errors.New("crash at " + p)
		}
		return nil
	}
	refunder := market.Refunder{PSP: e.psp}
	relay := &outbox.Relay{DB: e.db, Handlers: []outbox.Handler{refunder}}

	var wg sync.WaitGroup
	for b := 1; b <= buyers; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(b), 7))
			for round := 0; round < rounds; round++ {
				item := ids[r.IntN(len(ids))]
				k := fmt.Sprintf("chaos-%d-%d", b, round)
				for attempt := 0; attempt < 6; attempt++ { // client retries with the same key
					resp, _, err := e.svc.Purchase(ctx, int64(b), item, k)
					if err == nil {
						if resp.Status == 201 && r.IntN(3) == 0 {
							var o market.Order
							json.Unmarshal(resp.Body, &o)
							e.svc.Cancel(ctx, int64(b), o.ID)
						}
						break
					}
					time.Sleep(time.Duration(25+r.IntN(20)) * time.Millisecond)
				}
			}
		}(b)
	}
	wg.Wait()
	e.svc.Hook = nil
	e.psp.Faults.LoseResponseEvery.Store(0)
	e.psp.Faults.FailBeforeEvery.Store(0)
	if _, _, err := e.svc.Reconcile(ctx, 0); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if n, err := relay.Once(ctx); err != nil || n == 0 {
			break
		}
	}
	rep := e.audit(t)
	if rep.RefundsInFlight != 0 {
		t.Fatalf("refunds still in flight: %d", rep.RefundsInFlight)
	}
	if n := e.count(t, `SELECT count(*) FROM (SELECT item_id FROM orders WHERE status <> 'cancelled' GROUP BY item_id HAVING count(*) > 1) x`); n != 0 {
		t.Fatalf("%d items sold twice", n)
	}
	if n := e.count(t, `SELECT count(*) FROM orders WHERE status = 'pending_payment'`); n != 0 {
		t.Fatalf("%d orders left pending", n)
	}
	t.Logf("crashes=%d orders=%d live=%d cancelled=%d charges=%d", crashes.Load(),
		e.count(t, `SELECT count(*) FROM orders`),
		e.count(t, `SELECT count(*) FROM orders WHERE status <> 'cancelled'`),
		e.count(t, `SELECT count(*) FROM orders WHERE status = 'cancelled'`),
		e.count(t, `SELECT count(*) FROM psp.charges WHERE status <> 'declined'`))
}
