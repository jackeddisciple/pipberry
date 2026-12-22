package verifier

import (
	"context"
	"iter"
	"sync"
)

// each runs fn for every item, at most limit at once, and returns the first
// error, which stops the rest.
func each[T any](ctx context.Context, limit int, items iter.Seq[T], fn func(context.Context, T) error) error {
	return inOrder(ctx, limit, items, func(ctx context.Context, item T) (struct{}, error) {
		return struct{}{}, fn(ctx, item)
	}, func(struct{}) error { return nil })
}

// inOrder fetches up to window items at once and uses the results one by
// one, in the order of the items.
func inOrder[T, U any](ctx context.Context, window int, items iter.Seq[T], fetch func(context.Context, T) (U, error), use func(U) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel(nil)

	type result struct {
		value U
		err   error
	}
	slots := make(chan struct{}, window)
	pending := make(chan chan result, window)
	wg.Go(func() {
		defer close(pending)
		for item := range items {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			out := make(chan result, 1)
			pending <- out
			wg.Go(func() {
				v, err := fetch(ctx, item)
				out <- result{v, err}
			})
		}
	})
	var first error
	for out := range pending {
		r := <-out
		<-slots
		if first != nil {
			continue
		}
		if first = r.err; first == nil {
			first = use(r.value)
		}
		if first != nil {
			cancel(first)
		}
	}
	if first == nil {
		first = context.Cause(ctx)
	}
	return first
}
