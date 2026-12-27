// Package timeout provides context deadline tightening and local timeout
// budget execution helpers.
package timeout

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vesforge/resilience/core"
)

// WithBudget derives a context whose deadline is at most d from now, without
// extending an already-shorter deadline carried by ctx.
func WithBudget(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= d {
			return context.WithCancel(ctx)
		}
	}
	return context.WithTimeout(ctx, d)
}

// Execute runs fn with a timeout budget of d. When the local budget expires
// (and parent ctx is not already done), Execute returns an error wrapping core.ErrTimeout.
func Execute(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	_, err := Do(ctx, d, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

// Do runs fn with a timeout budget of d and returns its typed value.
func Do[T any](ctx context.Context, d time.Duration, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if d <= 0 {
		return fn(ctx)
	}

	budgetCtx, cancel := WithBudget(ctx, d)
	defer cancel()

	val, err := fn(budgetCtx)
	if err != nil {
		if errors.Is(budgetCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
			return zero, fmt.Errorf("%w: %w", core.ErrTimeout, err)
		}
		return zero, err
	}
	return val, nil
}
