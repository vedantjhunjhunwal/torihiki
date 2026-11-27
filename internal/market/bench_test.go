package market_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/vedantjhunjhunwal/torihiki/internal/market"
	"github.com/vedantjhunjhunwal/torihiki/internal/psp"
	"github.com/vedantjhunjhunwal/torihiki/internal/testdb"
)

// BenchmarkPurchase measures one full purchase saga (claim key, reserve,
// charge, mark paid, store response: 4 transactions plus the PSP call)
// against a real PostgreSQL.
func BenchmarkPurchase(b *testing.B) {
	d, _ := testdb.New(b)
	s := market.New(d, psp.New(d))
	ctx := context.Background()
	s.EnsureUser(ctx, 1, "seller")
	s.EnsureUser(ctx, 2, "buyer")
	ids := make([]int64, b.N)
	for i := range ids {
		it, err := s.ListItem(ctx, 1, market.NewItem{Title: "bench", Category: "c", Condition: "new", Price: 1000})
		if err != nil {
			b.Fatal(err)
		}
		ids[i] = it.ID
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, _, err := s.Purchase(ctx, 2, ids[i], fmt.Sprintf("bench-key-%d", i))
		if err != nil || r.Status != 201 {
			b.Fatal(err, r.Status)
		}
	}
}
