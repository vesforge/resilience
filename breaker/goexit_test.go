package breaker

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
)

func goexitIn(fn func()) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
	wg.Wait()
}

func TestGoexitReleasesHalfOpenProbe(t *testing.T) {
	clk := newFakeClock()
	b, err := New(Config{FailureThreshold: 1, OpenTimeout: time.Second, Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Execute(context.Background(), func(context.Context) error { return context.DeadlineExceeded })
	clk.Advance(2 * time.Second)
	goexitIn(func() {
		_ = b.Execute(context.Background(), func(context.Context) error { runtime.Goexit(); return nil })
	})
	// Probe slot must be released: breaker reopened (failure) then probe again after timeout.
	clk.Advance(2 * time.Second)
	if err := b.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("breaker wedged after Goexit: %v", err)
	}
	if b.State() != StateClosed {
		t.Fatalf("want closed, got %v", b.State())
	}
}

func TestGoexitInIsFailureReleasesProbe(t *testing.T) {
	clk := newFakeClock()
	calls := 0
	b, err := New(Config{FailureThreshold: 1, OpenTimeout: time.Second, Clock: clk,
		IsFailure: func(err error) bool {
			calls++
			if calls == 2 {
				runtime.Goexit()
			}
			return err != nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Execute(context.Background(), func(context.Context) error { return context.DeadlineExceeded })
	clk.Advance(2 * time.Second)
	goexitIn(func() { _ = b.Execute(context.Background(), func(context.Context) error { return nil }) })
	clk.Advance(2 * time.Second)
	if err := b.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("breaker wedged after Goexit in IsFailure: %v", err)
	}
}

func TestExpiredWindowRollsOverBeforeLateResult(t *testing.T) {
	clk := newFakeClock()
	b, err := New(Config{FailureThreshold: 2, Window: time.Second, Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	done1, _ := b.Allow()
	done2, _ := b.Allow()
	clk.Advance(2 * time.Second)
	done1(context.DeadlineExceeded)
	done2(context.DeadlineExceeded)
	if b.State() != StateClosed {
		t.Fatalf("stale-window failures must not trip: %v", b.State())
	}
}

func TestGoexitInDoAndOnStateChangeReleasesProbe(t *testing.T) {
	clk := newFakeClock()
	b, err := New(Config{FailureThreshold: 1, OpenTimeout: time.Second, HalfOpenMaxProbes: 1, Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Execute(context.Background(), func(context.Context) error { return context.DeadlineExceeded })
	clk.Advance(2 * time.Second)
	goexitIn(func() {
		_, _ = Do(context.Background(), b, func(context.Context) (int, error) {
			runtime.Goexit()
			return 0, nil
		})
	})
	clk.Advance(2 * time.Second)
	if v, err := Do(context.Background(), b, func(context.Context) (int, error) { return 42, nil }); err != nil || v != 42 {
		t.Fatalf("breaker wedged after Goexit in Do: v=%d err=%v", v, err)
	}

	// Goexit inside OnStateChange on Open->HalfOpen must release halfOpenInFlight.
	goexitOSC := true
	b2, err := New(Config{
		FailureThreshold:  1,
		OpenTimeout:       time.Second,
		HalfOpenMaxProbes: 1,
		Clock:             clk,
		OnStateChange: func(_ string, from, to State) {
			if goexitOSC && from == StateOpen && to == StateHalfOpen {
				runtime.Goexit()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = b2.Execute(context.Background(), func(context.Context) error { return context.DeadlineExceeded })
	clk.Advance(2 * time.Second)
	goexitIn(func() {
		_ = b2.Execute(context.Background(), func(context.Context) error { return nil })
	})
	goexitOSC = false
	if err := b2.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("breaker wedged after Goexit in OnStateChange: %v", err)
	}
	if b2.State() != StateClosed {
		t.Fatalf("want closed, got %v", b2.State())
	}
}
