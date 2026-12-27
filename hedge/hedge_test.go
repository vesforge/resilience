package hedge

import (
	"context"
	"errors"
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
		MaxTokens:        1,
		RefillPerSuccess: 0.1,
		MinTokensPerSec:  0.001,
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
