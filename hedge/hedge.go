// Package hedge implements hedged request execution to reduce tail latency
// while bounding extra traffic with an optional retry.Budget.
package hedge

import (
	"context"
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
	if cfg.MaxHedges == 0 {
		cfg.MaxHedges = 1
	}
	return &Hedger{cfg: cfg}, nil
}

type result[T any] struct {
	val T
	err error
}

// Do runs fn with hedging. It returns the first non-error result and cancels
// all other in-flight attempts. If every attempt fails, it returns the last error.
func Do[T any](ctx context.Context, h *Hedger, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if h == nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}

	hedgeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	totalMax := 1 + h.cfg.MaxHedges
	results := make(chan result[T], totalMax)

	launch := func() {
		go func() {
			val, err := fn(hedgeCtx)
			results <- result[T]{val: val, err: err}
		}()
	}

	launched := 1
	completed := 0
	hedgesStarted := 0
	var lastErr error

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
			if res.err == nil {
				cancel()
				h.cfg.Budget.RecordSuccess()
				return res.val, nil
			}
			lastErr = res.err
		case <-timer.C:
			if hedgesStarted < h.cfg.MaxHedges && (h.cfg.Budget == nil || h.cfg.Budget.TryConsume()) {
				hedgesStarted++
				launched++
				if h.cfg.OnHedge != nil {
					h.cfg.OnHedge(hedgesStarted)
				}
				launch()
				if hedgesStarted < h.cfg.MaxHedges {
					timer.Reset(h.cfg.Delay)
				}
			}
		case <-ctx.Done():
			cancel()
			return zero, ctx.Err()
		}
	}

	if lastErr != nil {
		return zero, lastErr
	}
	return zero, context.Canceled
}
