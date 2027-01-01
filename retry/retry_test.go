package retry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/vesforge/resilience/core"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type retryAfterErr struct {
	err error
	d   time.Duration
}

func (e retryAfterErr) Error() string             { return e.err.Error() }
func (e retryAfterErr) Unwrap() error             { return e.err }
func (e retryAfterErr) RetryAfter() time.Duration { return e.d }

func TestComputeDelayJitterStrategies(t *testing.T) {
	pNone, err := New(Config{
		BaseDelay:  10 * time.Millisecond,
		MaxDelay:   30 * time.Millisecond,
		Multiplier: 2,
		Jitter:     JitterNone,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if d := pNone.computeDelay(1, errors.New("e")); d != 10*time.Millisecond {
		t.Fatalf("attempt 1 got %v, want 10ms", d)
	}
	if d := pNone.computeDelay(2, errors.New("e")); d != 20*time.Millisecond {
		t.Fatalf("attempt 2 got %v, want 20ms", d)
	}
	if d := pNone.computeDelay(3, errors.New("e")); d != 30*time.Millisecond {
		t.Fatalf("attempt 3 got %v, want 30ms cap", d)
	}

	pEqual, _ := New(Config{
		BaseDelay:   20 * time.Millisecond,
		MaxDelay:    100 * time.Millisecond,
		Jitter:      JitterEqual,
		RandFloat64: func() float64 { return 0.5 },
	})
	if d := pEqual.computeDelay(1, errors.New("e")); d != 15*time.Millisecond {
		t.Fatalf("equal jitter got %v, want 15ms", d)
	}

	pFull, _ := New(Config{
		BaseDelay:   20 * time.Millisecond,
		MaxDelay:    100 * time.Millisecond,
		Jitter:      JitterFull,
		RandFloat64: func() float64 { return 0.25 },
	})
	if d := pFull.computeDelay(1, errors.New("e")); d != 5*time.Millisecond {
		t.Fatalf("full jitter got %v, want 5ms", d)
	}

	// Retry-After overrides backoff but respects MaxDelay cap.
	if d := pNone.computeDelay(1, retryAfterErr{err: errors.New("429"), d: 25 * time.Millisecond}); d != 25*time.Millisecond {
		t.Fatalf("retry-after got %v, want 25ms", d)
	}
	if d := pNone.computeDelay(1, retryAfterErr{err: errors.New("429"), d: time.Second}); d != 30*time.Millisecond {
		t.Fatalf("capped retry-after got %v, want 30ms", d)
	}
}

func TestRetryExecutionPermanentAndExhausted(t *testing.T) {
	var seen []int
	p, err := New(Config{
		MaxAttempts: 3,
		BaseDelay:   time.Millisecond,
		MaxDelay:    5 * time.Millisecond,
		Jitter:      JitterNone,
		OnRetry: func(attempt int, _ error, _ time.Duration) {
			seen = append(seen, attempt)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Succeeds on 3rd attempt.
	calls := 0
	val, err := Do(context.Background(), p, func(context.Context) (string, error) {
		calls++
		if calls < 3 {
			return "", errors.New("transient")
		}
		return "done", nil
	})
	if err != nil || val != "done" || calls != 3 || len(seen) != 2 {
		t.Fatalf("got val=%q err=%v calls=%d seen=%v", val, err, calls, seen)
	}

	// Permanent error short-circuits immediately.
	calls = 0
	permErr := errors.New("validation failed")
	err = p.Execute(context.Background(), func(context.Context) error {
		calls++
		return core.Permanent(permErr)
	})
	if !errors.Is(err, permErr) || calls != 1 {
		t.Fatalf("expected permanent stop after 1 call, got calls=%d err=%v", calls, err)
	}

	// Exhausted wraps ErrRetriesExhausted and last error.
	sentinel := errors.New("still down")
	err = p.Execute(context.Background(), func(context.Context) error { return sentinel })
	if !errors.Is(err, core.ErrRetriesExhausted) || !errors.Is(err, sentinel) {
		t.Fatalf("expected ErrRetriesExhausted wrapping sentinel, got %v", err)
	}
}

func TestRetryBudgetExhaustionAndRefill(t *testing.T) {
	clk := newFakeClock()
	budget, err := NewBudget(BudgetConfig{
		MaxTokens:        2,
		RefillPerSuccess: 1,
		MinTokensPerSec:  0.5,
		Clock:            clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	p, err := New(Config{
		MaxAttempts: 5,
		BaseDelay:   time.Millisecond,
		Jitter:      JitterNone,
		Budget:      budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	calls := 0
	err = p.Execute(context.Background(), func(context.Context) error {
		calls++
		return errors.New("overload")
	})
	if !errors.Is(err, core.ErrBudgetExhausted) {
		t.Fatalf("expected ErrBudgetExhausted, got %v", err)
	}
	// Initial attempt + 2 budget-funded retries = 3 calls.
	if calls != 3 {
		t.Fatalf("expected 3 calls, got %d", calls)
	}

	// Refill via time and success.
	clk.Advance(2 * time.Second) // +1 token
	budget.RecordSuccess()       // +1 token -> 2 total
	if got := budget.Tokens(); got != 2 {
		t.Fatalf("expected 2 tokens after refill, got %v", got)
	}
}

func TestRetryContextCancelMidSleep(t *testing.T) {
	p, err := New(Config{
		MaxAttempts: 3,
		BaseDelay:   time.Second,
		MaxDelay:    time.Second,
		Jitter:      JitterNone,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	err = p.Execute(ctx, func(context.Context) error { return errors.New("retry me") })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestRetryAndBudgetHardeningRegressions(t *testing.T) {
	// Reject NaN/Inf floats and invalid jitter strategy.
	for _, m := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := New(Config{Multiplier: m}); !errors.Is(err, core.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for Multiplier=%v, got %v", m, err)
		}
	}
	if _, err := New(Config{Jitter: JitterStrategy(99)}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid Jitter, got %v", err)
	}
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0.5} {
		if _, err := NewBudget(BudgetConfig{MaxTokens: v}); !errors.Is(err, core.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for MaxTokens=%v, got %v", v, err)
		}
	}
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := NewBudget(BudgetConfig{RefillPerSuccess: v}); !errors.Is(err, core.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for RefillPerSuccess=%v, got %v", v, err)
		}
		if _, err := NewBudget(BudgetConfig{MinTokensPerSec: v}); !errors.Is(err, core.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for MinTokensPerSec=%v, got %v", v, err)
		}
	}

	// DisableFloorRefill and DisableSuccessRefill truly disable refills.
	clk := newFakeClock()
	b, err := NewBudget(BudgetConfig{
		MaxTokens:            1,
		DisableFloorRefill:   true,
		DisableSuccessRefill: true,
		Clock:                clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	if !b.TryConsume() {
		t.Fatal("expected initial token")
	}
	clk.Advance(time.Hour)
	b.RecordSuccess()
	if got := b.Tokens(); got != 0 {
		t.Fatalf("expected 0 tokens with both refills disabled, got %v", got)
	}

	// MaxAttempts == 1 returns lastErr directly without wrapping ErrRetriesExhausted.
	pOne, err := New(Config{MaxAttempts: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sentinel := errors.New("single failure")
	gotErr := pOne.Execute(context.Background(), func(context.Context) error { return sentinel })
	if gotErr != sentinel || errors.Is(gotErr, core.ErrRetriesExhausted) {
		t.Fatalf("MaxAttempts=1 got %v, want unwrapped sentinel", gotErr)
	}

	// defaultRetryIf retries core.ErrTimeout even when wrapping context.DeadlineExceeded.
	wrappedTimeout := fmt.Errorf("%w: %w", core.ErrTimeout, context.DeadlineExceeded)
	if !defaultRetryIf(wrappedTimeout) {
		t.Fatal("expected defaultRetryIf to retry core.ErrTimeout wrapping context.DeadlineExceeded")
	}

	// RandFloat64 returning NaN or Inf produces bounded delay.
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		pRand, err := New(Config{
			BaseDelay:   10 * time.Millisecond,
			MaxDelay:    50 * time.Millisecond,
			Jitter:      JitterFull,
			RandFloat64: func() float64 { return bad },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		d := pRand.computeDelay(1, errors.New("e"))
		if d < 0 || d > 50*time.Millisecond {
			t.Fatalf("RandFloat64=%v produced out-of-bounds delay %v", bad, d)
		}
	}

	// Deadline check stops before consuming budget, OnRetry, or sleeping.
	budget, err := NewBudget(BudgetConfig{
		MaxTokens:            1,
		DisableFloorRefill:   true,
		DisableSuccessRefill: true,
		Clock:                clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	onRetryCalled := false
	pClk, err := New(Config{
		MaxAttempts: 3,
		BaseDelay:   10 * time.Second,
		MaxDelay:    10 * time.Second,
		Jitter:      JitterNone,
		Budget:      budget,
		OnRetry:     func(int, error, time.Duration) { onRetryCalled = true },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	transientErr := errors.New("transient")
	err = pClk.Execute(ctx, func(context.Context) error { return transientErr })
	if !errors.Is(err, ErrDelayExceedsDeadline) || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, transientErr) {
		t.Fatalf("expected ErrDelayExceedsDeadline wrapping DeadlineExceeded and lastErr, got %v", err)
	}
	if onRetryCalled {
		t.Fatal("OnRetry must not be called when delay >= remaining deadline")
	}
	if got := budget.Tokens(); got != 1 {
		t.Fatalf("budget token must not be consumed when delay >= remaining deadline, got %v", got)
	}

	// Small MaxDelay with omitted BaseDelay preserves MaxDelay instead of raising it to 100ms.
	pSmallMax, err := New(Config{MaxDelay: 50 * time.Millisecond, Jitter: JitterNone})
	if err != nil {
		t.Fatalf("New small MaxDelay: %v", err)
	}
	if d := pSmallMax.computeDelay(1, errors.New("e")); d != 50*time.Millisecond {
		t.Fatalf("expected BaseDelay capped to explicit MaxDelay 50ms, got %v", d)
	}
	if d := pSmallMax.computeDelay(3, errors.New("e")); d != 50*time.Millisecond {
		t.Fatalf("expected MaxDelay preserved at 50ms, got %v", d)
	}

	// Nil Policy safety.
	var nilPolicy *Policy
	if nilPolicy.MaxAttempts() != 1 {
		t.Fatalf("expected nil Policy MaxAttempts=1, got %d", nilPolicy.MaxAttempts())
	}

	// Mid-flight context cancellation does not burn budget or call OnRetry.
	cancelBudget, err := NewBudget(BudgetConfig{
		MaxTokens:            1,
		DisableFloorRefill:   true,
		DisableSuccessRefill: true,
		Clock:                clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	cancelOnRetry := false
	pCancel, err := New(Config{
		MaxAttempts: 3,
		BaseDelay:   time.Millisecond,
		MaxDelay:    5 * time.Millisecond,
		Jitter:      JitterNone,
		Budget:      cancelBudget,
		OnRetry:     func(int, error, time.Duration) { cancelOnRetry = true },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	midCtx, midCancel := context.WithCancel(context.Background())
	err = pCancel.Execute(midCtx, func(context.Context) error {
		midCancel()
		return errors.New("transient error during cancel")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on mid-flight cancel, got %v", err)
	}
	if cancelOnRetry {
		t.Fatal("OnRetry must not be called on mid-flight context cancellation")
	}
	if got := cancelBudget.Tokens(); got != 1 {
		t.Fatalf("budget token must not be consumed on mid-flight cancel, got %v", got)
	}
}

func TestRetryPermanentAndBeforeSleepIsolation(t *testing.T) {
	// Custom RetryIf must not override core.Permanent.
	calls := 0
	p, err := New(Config{
		MaxAttempts: 3,
		BaseDelay:   time.Millisecond,
		RetryIf:     func(err error) bool { return err != nil },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sentinel := errors.New("permanent boom")
	err = p.Execute(context.Background(), func(context.Context) error {
		calls++
		return core.Permanent(sentinel)
	})
	if !errors.Is(err, sentinel) || calls != 1 {
		t.Fatalf("expected Permanent to stop immediately (calls=1), got calls=%d err=%v", calls, err)
	}

	// Outer WithBeforeSleep must not leak into nested retry.Do.
	outerSleeps := 0
	innerSleeps := 0
	pOuter, _ := New(Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: JitterNone})
	pInner, _ := New(Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: JitterNone})
	ctx := WithBeforeSleep(context.Background(), func(int, time.Duration) { outerSleeps++ })
	_, _ = Do(ctx, pOuter, func(fnCtx context.Context) (int, error) {
		innerCtx := WithBeforeSleep(fnCtx, func(int, time.Duration) { innerSleeps++ })
		return Do(innerCtx, pInner, func(context.Context) (int, error) {
			return 0, errors.New("inner fail")
		})
	})
	if outerSleeps != 1 {
		t.Fatalf("expected outer beforeSleep called once (not leaked into inner), got %d", outerSleeps)
	}
	if innerSleeps != 2 {
		t.Fatalf("expected inner beforeSleep called twice (once per outer attempt), got %d", innerSleeps)
	}
}
