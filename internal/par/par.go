// Package par runs work concurrently with a bound on parallelism.
package par

import (
	"context"
	"sync"
)

// Map calls fn for every element of in, using at most workers goroutines,
// and returns results and errors in input order. Once ctx is cancelled no new
// calls start; the remaining elements get ctx.Err(). Map always waits for
// running calls to return, so no goroutine outlives it.
func Map[T, R any](ctx context.Context, in []T, workers int, fn func(context.Context, T) (R, error)) ([]R, []error) {
	out := make([]R, len(in))
	errs := make([]error, len(in))
	if workers < 1 {
		workers = 1
	}
	workers = min(workers, len(in))
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := range jobs {
				out[i], errs[i] = fn(ctx, in[i])
			}
		}()
	}
	i := 0
feed:
	for ; i < len(in); i++ {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	for ; i < len(in); i++ {
		errs[i] = ctx.Err()
	}
	return out, errs
}
