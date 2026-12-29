// Package hedge implements hedged request execution to reduce tail latency
// while bounding extra traffic with an optional retry.Budget.
package hedge

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/retry"
)

// Config configures a Hedger.
type Config struct {
	// Delay is how long to wait before launching the next hedged attempt.
	// Must be greater than zero.
	Delay time.Duration

	// MaxHedges is the maximum number of additional hedged attempts beyond the
	// primary attempt. Defaults to 1.
	MaxHedges int

	// Budget optionally gates each hedged attempt to avoid load amplification.
	Budget *retry.Budget

	// OnHedge is invoked right before launching each hedged attempt (1-based hedge index).
	OnHedge func(attempt int)
}

// Hedger dispatches duplicate backup attempts after Delay and cancels slower
// attempts as soon as the first successful result arrives.
type Hedger struct {
	cfg Config
}

// New creates and validates a Hedger.
func New(cfg Config) (*Hedger, error) {
	if cfg.Delay <= 0 {
		return nil, core.InvalidConfigf("hedge delay must be > 0, got %v", cfg.Delay)
	}
	if cfg.MaxHedges < 0 {
		return nil, core.InvalidConfigf("hedge max hedges must be non-negative")
	}
	if cfg.MaxHedges == math.MaxInt {
		return nil, core.InvalidConfigf("hedge max hedges must be less than math.MaxInt")
	}
	if cfg.MaxHedges == 0 {
		cfg.MaxHedges = 1
	}
	return &Hedger{cfg: cfg}, nil
}

// Execute runs fn with hedging. It is safe to call on a nil receiver.
func (h *Hedger) Execute(ctx context.Context, fn func(context.Context) error) error {
	_, err := Do(ctx, h, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

type result[T any] struct {
	val      T
	err      error
	panicked bool
	panicVal any
}

// Do runs fn with hedging. It returns the first non-error result and cancels
// all other in-flight attempts. If every attempt fails, it returns the last error.
func Do[T any](ctx context.Context, h *Hedger, fn func(context.Context) (T, error)) (T, error) {
	return DoWithDiscard(ctx, h, fn, nil)
}

// DoWithDiscard runs fn with hedging and invokes discard on any losing attempt's
// value that completes with a nil error after another attempt has already won
// or ctx has been canceled. Panics inside spawned attempts are re-panicked on
// the caller goroutine.
func DoWithDiscard[T any](ctx context.Context, h *Hedger, fn func(context.Context) (T, error), discard func(T)) (T, error) {
	var zero T
	if h == nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if h.cfg.MaxHedges == math.MaxInt {
		return zero, core.InvalidConfigf("hedge max hedges must be less than math.MaxInt")
	}

	hedgeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Allocate a small buffer lazily; drain always consumes stragglers, so a huge
	// MaxHedges never translates into a huge channel allocation.
	results := make(chan result[T], min(1+h.cfg.MaxHedges, 8))

	launch := func() {
		go func() {
			var res result[T]
			normal := false
			defer func() {
				if r := recover(); r != nil {
					res = result[T]{panicked: true, panicVal: r}
				} else if !normal {
					res = result[T]{err: errors.New("resilience: hedged attempt exited abnormally")}
				}
				results <- res
			}()
			val, err := fn(hedgeCtx)
			normal = true
			res = result[T]{val: val, err: err}
		}()
	}

	drain := func(remaining int) {
		if remaining <= 0 {
			return
		}
		go func() {
			for i := 0; i < remaining; i++ {
				res := <-results
				if discard != nil && res.err == nil && !res.panicked {
					func() {
						defer func() { _ = recover() }()
						discard(res.val)
					}()
				}
			}
		}()
	}

	launched := 1
	completed := 0
	hedgesStarted := 0
	ticks := 0
	var lastErr error
	drained := false
	defer func() {
		if !drained {
			cancel()
			drain(launched - completed)
		}
	}()

	launch()

	timer := time.NewTimer(h.cfg.Delay)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	for completed < launched {
		select {
		case res := <-results:
			completed++
			if res.panicked {
				cancel()
				drained = true
				drain(launched - completed)
				panic(res.panicVal)
			}
			if res.err == nil {
				cancel()
				drained = true
				drain(launched - completed)
				h.cfg.Budget.RecordSuccess()
				return res.val, nil
			}
			lastErr = res.err
		case <-timer.C:
			ticks++
			if hedgesStarted < h.cfg.MaxHedges && (h.cfg.Budget == nil || h.cfg.Budget.TryConsume()) {
				nextHedge := hedgesStarted + 1
				if h.cfg.OnHedge != nil {
					h.cfg.OnHedge(nextHedge)
				}
				hedgesStarted = nextHedge
				launched++
				launch()
			}
			if ticks < h.cfg.MaxHedges && hedgesStarted < h.cfg.MaxHedges {
				timer.Reset(h.cfg.Delay)
			}
		case <-ctx.Done():
			cancel()
			drained = true
			drain(launched - completed)
			return zero, ctx.Err()
		}
	}

	drained = true
	if lastErr != nil {
		return zero, lastErr
	}
	return zero, context.Canceled
}
