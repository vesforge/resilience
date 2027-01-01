package hedge

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/retry"
)

func TestHedgeReturnsFastBackupAndCancelsSlowPrimary(t *testing.T) {
	var calls atomic.Int32
	var primaryCanceled atomic.Bool
	var hedgeEvents atomic.Int32

	h, err := New(Config{
		Delay:     25 * time.Millisecond,
		MaxHedges: 1,
		OnHedge:   func(_ int) { hedgeEvents.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	val, err := Do(context.Background(), h, func(ctx context.Context) (string, error) {
		n := calls.Add(1)
		if n == 1 {
			<-ctx.Done()
			primaryCanceled.Store(true)
			return "", ctx.Err()
		}
		return "backup", nil
	})
	if err != nil || val != "backup" {
		t.Fatalf("got (%q, %v), want (backup, nil)", val, err)
	}
	if hedgeEvents.Load() != 1 {
		t.Fatalf("expected 1 hedge event, got %d", hedgeEvents.Load())
	}

	deadline := time.Now().Add(200 * time.Millisecond)
	for !primaryCanceled.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !primaryCanceled.Load() {
		t.Fatal("expected slow primary attempt to be canceled")
	}
}

func TestHedgeBudgetBlocksExtraAttempts(t *testing.T) {
	budget, err := retry.NewBudget(retry.BudgetConfig{
		MaxTokens:            1,
		DisableSuccessRefill: true,
		DisableFloorRefill:   true,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	// Exhaust the single token so hedging cannot fire.
	if !budget.TryConsume() {
		t.Fatal("expected initial token")
	}

	h, err := New(Config{
		Delay:     15 * time.Millisecond,
		MaxHedges: 2,
		Budget:    budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var calls atomic.Int32
	val, err := Do(context.Background(), h, func(context.Context) (string, error) {
		calls.Add(1)
		time.Sleep(40 * time.Millisecond)
		return "primary", nil
	})
	if err != nil || val != "primary" {
		t.Fatalf("got (%q, %v)", val, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected only 1 call with exhausted budget, got %d", calls.Load())
	}
}

func TestHedgeAllFailAndInvalidConfig(t *testing.T) {
	if _, err := New(Config{Delay: 0}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if _, err := New(Config{Delay: 10 * time.Millisecond, MaxHedges: -1}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}

	h, _ := New(Config{Delay: 10 * time.Millisecond, MaxHedges: 1})
	boom := errors.New("boom")
	_, err := Do(context.Background(), h, func(context.Context) (string, error) {
		time.Sleep(25 * time.Millisecond)
		return "", boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom, got %v", err)
	}
}

func TestHedgePanicRecoveryDiscardAndExecute(t *testing.T) {
	if _, err := New(Config{Delay: 10 * time.Millisecond, MaxHedges: math.MaxInt}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for math.MaxInt MaxHedges, got %v", err)
	}

	h, err := New(Config{Delay: 15 * time.Millisecond, MaxHedges: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Panic inside spawned goroutine re-panics on caller goroutine.
	var panicked atomic.Bool
	func() {
		defer func() {
			if r := recover(); r == "hedge boom" {
				panicked.Store(true)
			}
		}()
		_, _ = Do(context.Background(), h, func(context.Context) (string, error) {
			panic("hedge boom")
		})
	}()
	if !panicked.Load() {
		t.Fatal("expected hedge panic to propagate to caller goroutine")
	}

	// DoWithDiscard invokes discard for losing attempt's successful result.
	var discarded atomic.Int32
	var calls atomic.Int32
	releasePrimary := make(chan struct{})
	val, err := DoWithDiscard(context.Background(), h, func(context.Context) (string, error) {
		if calls.Add(1) == 1 {
			<-releasePrimary
			return "late-primary", nil
		}
		return "fast-backup", nil
	}, func(v string) {
		if v == "late-primary" {
			discarded.Add(1)
		}
	})
	close(releasePrimary)
	if err != nil || val != "fast-backup" {
		t.Fatalf("got (%q, %v), want (fast-backup, nil)", val, err)
	}
	deadline := time.Now().Add(200 * time.Millisecond)
	for discarded.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if discarded.Load() != 1 {
		t.Fatalf("expected losing result to be discarded once, got %d", discarded.Load())
	}

	// Execute works on non-nil and nil receivers.
	if err := h.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	var nilH *Hedger
	if err := nilH.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("nil Execute: %v", err)
	}
}

func TestDoWithDiscardPanicAndBudgetRecovery(t *testing.T) {
	// Panicking discard must not crash the process.
	h, err := New(Config{Delay: 5 * time.Millisecond, MaxHedges: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	release := make(chan struct{})
	discarded := make(chan struct{})
	var calls atomic.Int32
	val, err := DoWithDiscard(context.Background(), h, func(context.Context) (string, error) {
		if calls.Add(1) == 1 {
			<-release
			return "late", nil
		}
		return "fast", nil
	}, func(string) {
		close(discarded)
		panic("discard boom")
	})
	close(release)
	if err != nil || val != "fast" {
		t.Fatalf("got (%q, %v), want (fast, nil)", val, err)
	}
	select {
	case <-discarded:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for discard callback")
	}

	// Budget exhausted on first tick must reset timer and fire hedge on tick 2 after refill.
	baseTime := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var clockCalls atomic.Int32
	clk := funcClock(func() time.Time {
		// Calls: 1=NewBudget, 2=initial TryConsume, 3=tick 1 TryConsume (still empty), 4+=refilled.
		if clockCalls.Add(1) >= 4 {
			return baseTime.Add(2 * time.Second)
		}
		return baseTime
	})
	refillBudget, err := retry.NewBudget(retry.BudgetConfig{
		MaxTokens:            1,
		MinTokensPerSec:      1,
		DisableSuccessRefill: true,
		Clock:                clk,
	})
	if err != nil {
		t.Fatalf("NewBudget refill: %v", err)
	}
	if !refillBudget.TryConsume() {
		t.Fatal("expected consume on refillBudget")
	}
	hBudget, err := New(Config{
		Delay:     5 * time.Millisecond,
		MaxHedges: 2,
		Budget:    refillBudget,
	})
	if err != nil {
		t.Fatalf("New hBudget refill: %v", err)
	}
	var bCalls atomic.Int32
	bVal, bErr := Do(context.Background(), hBudget, func(ctx context.Context) (string, error) {
		if bCalls.Add(1) == 1 {
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "refilled-hedge", nil
	})
	if bErr != nil || bVal != "refilled-hedge" || bCalls.Load() != 2 || clockCalls.Load() < 4 {
		t.Fatalf("expected refilled hedge on tick 2, got (%q, %v) calls=%d clockCalls=%d", bVal, bErr, bCalls.Load(), clockCalls.Load())
	}

	// runtime.Goexit inside hedged fn must return an error, not false success.
	_, goexitErr := Do(context.Background(), h, func(context.Context) (string, error) {
		runtime.Goexit()
		return "", nil
	})
	if goexitErr == nil {
		t.Fatal("expected error when hedged attempt calls runtime.Goexit")
	}

	// Panicking OnHedge propagates cleanly without wedging caller.
	hPanic, err := New(Config{
		Delay:     5 * time.Millisecond,
		MaxHedges: 1,
		OnHedge:   func(int) { panic("on-hedge boom") },
	})
	if err != nil {
		t.Fatalf("New hPanic: %v", err)
	}
	var caught atomic.Bool
	func() {
		defer func() {
			if r := recover(); r == "on-hedge boom" {
				caught.Store(true)
			}
		}()
		_, _ = Do(context.Background(), hPanic, func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		})
	}()
	if !caught.Load() {
		t.Fatal("expected OnHedge panic to propagate")
	}
}

type funcClock func() time.Time

func (f funcClock) Now() time.Time { return f() }
