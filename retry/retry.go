package retry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/vesforge/resilience/core"
)

// ErrDelayExceedsDeadline is returned (wrapped with context.DeadlineExceeded)
// when the computed retry delay would exceed the context deadline.
var ErrDelayExceedsDeadline = errors.New("resilience: retry delay exceeds deadline")

// JitterStrategy selects how randomization is applied to exponential backoff delays.
type JitterStrategy int

const (
	// JitterFull randomizes the delay uniformly in [0, capDelay).
	JitterFull JitterStrategy = iota
	// JitterEqual keeps half of capDelay and randomizes the remaining half.
	JitterEqual
	// JitterNone disables jitter and returns the deterministic capped delay.
	JitterNone
)

// Config configures a retry Policy.
type Config struct {
	// MaxAttempts is the total number of attempts including the initial call.
	// Defaults to 3.
	MaxAttempts int

	// BaseDelay is the initial backoff delay before attempt 2. Defaults to 100ms.
	BaseDelay time.Duration

	// MaxDelay caps both computed backoff and Retry-After delays. Defaults to 5s.
	MaxDelay time.Duration

	// Multiplier scales the backoff delay per failed attempt. Defaults to 2.0.
	Multiplier float64

	// Jitter controls backoff randomization. Defaults to JitterFull.
	Jitter JitterStrategy

	// Budget optionally limits retry volume using a shared token bucket.
	Budget *Budget

	// RetryIf decides whether an error is retryable.
	// Defaults to retrying non-nil errors that are not permanent, canceled, or deadline exceeded.
	RetryIf func(err error) bool

	// OnRetry is invoked right before sleeping for the next retry attempt.
	// attempt is the 1-based failed attempt number that triggered the retry.
	OnRetry func(attempt int, err error, delay time.Duration)

	// RandFloat64 returns a float in [0.0, 1.0). Defaults to math/rand/v2.Float64.
	RandFloat64 func() float64
}

// Policy executes operations with bounded exponential backoff and jitter.
type Policy struct {
	cfg Config
}

// New creates and validates a retry Policy.
func New(cfg Config) (*Policy, error) {
	if cfg.MaxAttempts < 0 {
		return nil, core.InvalidConfigf("retry max attempts must be non-negative")
	}
	if cfg.BaseDelay < 0 {
		return nil, core.InvalidConfigf("retry base delay must be non-negative")
	}
	if cfg.MaxDelay < 0 {
		return nil, core.InvalidConfigf("retry max delay must be non-negative")
	}
	if math.IsNaN(cfg.Multiplier) || math.IsInf(cfg.Multiplier, 0) || cfg.Multiplier < 0 {
		return nil, core.InvalidConfigf("retry multiplier must be finite and non-negative, got %v", cfg.Multiplier)
	}
	switch cfg.Jitter {
	case JitterFull, JitterEqual, JitterNone:
	default:
		return nil, core.InvalidConfigf("retry jitter strategy %d is invalid", cfg.Jitter)
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.MaxDelay == 0 {
		cfg.MaxDelay = 5 * time.Second
	}
	if cfg.BaseDelay == 0 {
		cfg.BaseDelay = min(100*time.Millisecond, cfg.MaxDelay)
	}
	if cfg.MaxDelay < cfg.BaseDelay {
		cfg.MaxDelay = cfg.BaseDelay
	}
	if cfg.Multiplier == 0 {
		cfg.Multiplier = 2.0
	}
	if cfg.RetryIf == nil {
		cfg.RetryIf = defaultRetryIf
	}
	if cfg.RandFloat64 == nil {
		cfg.RandFloat64 = rand.Float64
	}
	return &Policy{cfg: cfg}, nil
}

func defaultRetryIf(err error) bool {
	if err == nil {
		return false
	}
	if core.IsPermanent(err) {
		return false
	}
	if errors.Is(err, core.ErrTimeout) {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

// MaxAttempts returns the configured total attempt count.
func (p *Policy) MaxAttempts() int {
	if p == nil {
		return 1
	}
	return p.cfg.MaxAttempts
}

// Execute runs fn according to the retry policy.
func (p *Policy) Execute(ctx context.Context, fn func(context.Context) error) error {
	_, err := Do(ctx, p, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

type beforeSleepKey struct{}

// WithBeforeSleep attaches a callback invoked immediately before each retry backoff sleep.
func WithBeforeSleep(ctx context.Context, fn func(attempt int, delay time.Duration)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, beforeSleepKey{}, fn)
}

// Do runs fn according to policy p and returns its typed value.
func Do[T any](ctx context.Context, p *Policy, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if p == nil {
		return fn(ctx)
	}
	beforeSleep, _ := ctx.Value(beforeSleepKey{}).(func(int, time.Duration))

	var lastErr error
	for attempt := 1; attempt <= p.cfg.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}

		fnCtx := ctx
		if beforeSleep != nil {
			fnCtx = context.WithValue(ctx, beforeSleepKey{}, nil)
		}
		val, err := fn(fnCtx)
		if err == nil {
			p.cfg.Budget.RecordSuccess()
			return val, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return zero, ctxErr
		}
		lastErr = err

		if core.IsPermanent(err) || !p.cfg.RetryIf(err) {
			return zero, err
		}
		if attempt == p.cfg.MaxAttempts {
			if p.cfg.MaxAttempts == 1 {
				return zero, lastErr
			}
			return zero, fmt.Errorf("%w: %w", core.ErrRetriesExhausted, lastErr)
		}

		delay := p.computeDelay(attempt, err)
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining <= 0 || delay >= remaining {
				return zero, fmt.Errorf("%w: %w: %w", ErrDelayExceedsDeadline, context.DeadlineExceeded, lastErr)
			}
		}
		if p.cfg.Budget != nil && !p.cfg.Budget.TryConsume() {
			return zero, fmt.Errorf("%w: %w", core.ErrBudgetExhausted, lastErr)
		}
		if beforeSleep != nil {
			beforeSleep(attempt, delay)
		}
		if p.cfg.OnRetry != nil {
			p.cfg.OnRetry(attempt, err, delay)
		}
		if sleepErr := core.SleepContext(ctx, delay); sleepErr != nil {
			return zero, sleepErr
		}
	}

	return zero, fmt.Errorf("%w: %w", core.ErrRetriesExhausted, lastErr)
}

func (p *Policy) computeDelay(attempt int, err error) time.Duration {
	if ra, ok := core.RetryAfterDuration(err); ok {
		if ra > p.cfg.MaxDelay {
			return p.cfg.MaxDelay
		}
		return ra
	}

	exp := float64(p.cfg.BaseDelay) * math.Pow(p.cfg.Multiplier, float64(attempt-1))
	capped := time.Duration(math.Min(exp, float64(p.cfg.MaxDelay)))
	if math.IsNaN(exp) || capped < 0 || capped > p.cfg.MaxDelay {
		capped = p.cfg.MaxDelay
	}

	r := p.cfg.RandFloat64()
	if math.IsNaN(r) || r < 0 {
		r = 0
	} else if math.IsInf(r, 1) || r >= 1 {
		r = math.Nextafter(1.0, 0.0)
	}

	switch p.cfg.Jitter {
	case JitterNone:
		return capped
	case JitterEqual:
		half := capped / 2
		return half + time.Duration(r*float64(capped-half))
	default:
		return time.Duration(r * float64(capped))
	}
}
