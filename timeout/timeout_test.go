package timeout

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vesforge/resilience/core"
)

func TestWithBudgetNeverExtendsParentDeadline(t *testing.T) {
	parent, pCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer pCancel()
	parentDeadline, _ := parent.Deadline()

	child, cCancel := WithBudget(parent, time.Second)
	defer cCancel()
	childDeadline, ok := child.Deadline()
	if !ok {
		t.Fatal("expected deadline on child context")
	}
	if childDeadline.After(parentDeadline) {
		t.Fatalf("child deadline %v extended parent deadline %v", childDeadline, parentDeadline)
	}
}

func TestExecuteAndDoTimeout(t *testing.T) {
	// Completes within budget.
	val, err := Do(context.Background(), 100*time.Millisecond, func(context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || val != 42 {
		t.Fatalf("got (%d, %v), want (42, nil)", val, err)
	}

	// Zero budget delegates directly.
	if err := Execute(context.Background(), 0, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("zero budget failed: %v", err)
	}

	// Negative budget fails immediately with core.ErrTimeout without invoking fn.
	called := false
	err = Execute(context.Background(), -time.Millisecond, func(context.Context) error {
		called = true
		return nil
	})
	if called || !errors.Is(err, core.ErrTimeout) {
		t.Fatalf("negative budget: got called=%v err=%v, want false/ErrTimeout", called, err)
	}

	// WithBudget records core.ErrTimeout as context cause.
	causeCtx, causeCancel := WithBudget(context.Background(), 15*time.Millisecond)
	defer causeCancel()
	<-causeCtx.Done()
	if !errors.Is(context.Cause(causeCtx), core.ErrTimeout) {
		t.Fatalf("expected context.Cause ErrTimeout, got %v", context.Cause(causeCtx))
	}

	// WithBudget(ctx, 0) adds no deadline; WithBudget(ctx, -1) expires immediately with ErrTimeout cause.
	zeroCtx, zeroCancel := WithBudget(context.Background(), 0)
	defer zeroCancel()
	if _, hasDeadline := zeroCtx.Deadline(); hasDeadline {
		t.Fatal("WithBudget(0) must not add a deadline")
	}
	negCtx, negCancel := WithBudget(context.Background(), -time.Millisecond)
	defer negCancel()
	<-negCtx.Done()
	if !errors.Is(context.Cause(negCtx), core.ErrTimeout) {
		t.Fatalf("WithBudget(-1) cause=%v, want core.ErrTimeout", context.Cause(negCtx))
	}

	// Local timeout wraps core.ErrTimeout.
	err = Execute(context.Background(), 20*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, core.ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}

	// Parent cancellation is preserved rather than wrapped as core.ErrTimeout.
	parent, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	err = Execute(parent, time.Second, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, core.ErrTimeout) {
		t.Fatalf("expected plain context.Canceled, got %v", err)
	}
}
