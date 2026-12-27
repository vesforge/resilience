package core

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

type sampleRetryAfterErr struct {
	err error
	d   time.Duration
}

func (e sampleRetryAfterErr) Error() string             { return e.err.Error() }
func (e sampleRetryAfterErr) Unwrap() error             { return e.err }
func (e sampleRetryAfterErr) RetryAfter() time.Duration { return e.d }

func TestPermanentError(t *testing.T) {
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must return nil")
	}
	base := errors.New("bad request")
	wrapped := Permanent(base)
	if !IsPermanent(wrapped) {
		t.Fatal("expected IsPermanent to be true")
	}
	if !errors.Is(wrapped, base) {
		t.Fatal("expected wrapped error to match base error")
	}
	if wrapped.Error() != base.Error() {
		t.Fatalf("got %q, want %q", wrapped.Error(), base.Error())
	}
	if Permanent(wrapped) != wrapped {
		t.Fatal("Permanent should not double-wrap an already permanent error")
	}
	outer := fmt.Errorf("request failed: %w", wrapped)
	if !IsPermanent(outer) {
		t.Fatal("expected IsPermanent to detect nested permanent error")
	}
	var nilPerm *PermanentError
	if nilPerm.Unwrap() != nil || nilPerm.Error() == "" {
		t.Fatal("unexpected nil PermanentError behavior")
	}
}

func TestRetryAfterDuration(t *testing.T) {
	base := errors.New("too many requests")
	if _, ok := RetryAfterDuration(base); ok {
		t.Fatal("expected ok=false for plain error")
	}
	err := sampleRetryAfterErr{err: base, d: 250 * time.Millisecond}
	got, ok := RetryAfterDuration(fmt.Errorf("wrap: %w", err))
	if !ok || got != 250*time.Millisecond {
		t.Fatalf("got (%v, %v), want (250ms, true)", got, ok)
	}
	zero := sampleRetryAfterErr{err: base, d: 0}
	if _, ok := RetryAfterDuration(zero); ok {
		t.Fatal("expected ok=false for non-positive duration")
	}
}

func TestRealClockAndSleepContext(t *testing.T) {
	var clk Clock = RealClock{}
	start := clk.Now()
	if err := SleepContext(context.Background(), 0); err != nil {
		t.Fatalf("SleepContext(0): %v", err)
	}
	if err := SleepContext(context.Background(), 10*time.Millisecond); err != nil {
		t.Fatalf("SleepContext(10ms): %v", err)
	}
	if clk.Now().Before(start) {
		t.Fatal("clock went backwards")
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(SleepContext(canceled, 0), context.Canceled) {
		t.Fatal("expected context.Canceled for already canceled ctx with d=0")
	}

	ctx, cancel2 := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel2()
	}()
	if !errors.Is(SleepContext(ctx, time.Second), context.Canceled) {
		t.Fatal("expected context.Canceled when ctx canceled mid-sleep")
	}
}

func TestInvalidConfigf(t *testing.T) {
	err := InvalidConfigf("value=%d", 42)
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
}
