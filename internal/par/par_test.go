package par_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/par"
)

func TestMapKeepsOrderAndBoundsConcurrency(t *testing.T) {
	in := make([]int, 200)
	for i := range in {
		in[i] = i
	}
	var active, peak atomic.Int64
	out, errs := par.Map(context.Background(), in, 8, func(_ context.Context, x int) (string, error) {
		n := active.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		active.Add(-1)
		if x%50 == 49 {
			return "", fmt.Errorf("bad %d", x)
		}
		return fmt.Sprint(x * 2), nil
	})
	if peak.Load() > 8 || peak.Load() < 2 {
		t.Fatalf("peak concurrency %d, want 2..8", peak.Load())
	}
	for i := range in {
		if i%50 == 49 {
			if errs[i] == nil {
				t.Fatalf("error %d lost", i)
			}
			continue
		}
		if errs[i] != nil || out[i] != fmt.Sprint(i*2) {
			t.Fatalf("index %d: %q %v", i, out[i], errs[i])
		}
	}
}

func TestMapStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int64
	_, errs := par.Map(ctx, make([]int, 1000), 4, func(ctx context.Context, _ int) (int, error) {
		if calls.Add(1) == 20 {
			cancel()
		}
		time.Sleep(100 * time.Microsecond)
		return 0, nil
	})
	if calls.Load() >= 1000 {
		t.Fatal("kept going after cancel")
	}
	if !errors.Is(errs[len(errs)-1], context.Canceled) {
		t.Fatalf("unstarted items should report context.Canceled, got %v", errs[len(errs)-1])
	}
}

func TestMapEmptyInput(t *testing.T) {
	out, errs := par.Map(context.Background(), []int(nil), 4, func(context.Context, int) (int, error) { return 1, nil })
	if len(out) != 0 || len(errs) != 0 {
		t.Fatal("non-empty result for empty input")
	}
}

func ExampleMap() {
	words := []string{"ナイキ", "アディダス", "ユニクロ"}
	lengths, _ := par.Map(context.Background(), words, 2, func(_ context.Context, w string) (int, error) {
		return len([]rune(w)), nil
	})
	fmt.Println(lengths)
	// Output: [3 5 4]
}
