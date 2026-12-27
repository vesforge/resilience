package breaker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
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

func (c *fakeClock) Since(t time.Time) time.Duration {
	return c.Now().Sub(t)
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestBreakerConsecutiveFailuresAndRecovery(t *testing.T) {
	clk := newFakeClock()
	var transitions []string
	var mu sync.Mutex

	b, err := New(Config{
		Name:              "payments",
		FailureThreshold:  3,
		OpenTimeout:       10 * time.Second,
		HalfOpenMaxProbes: 1,
		SuccessThreshold:  2,
		Clock:             clk,
		OnStateChange: func(name string, from, to State) {
			mu.Lock()
			defer mu.Unlock()
			transitions = append(transitions, name+":"+from.String()+"->"+to.String())
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if b.State() != StateClosed {
		t.Fatalf("got %v, want closed", b.State())
	}

	// context.Canceled should not count as failure by default.
	if err := b.Execute(context.Background(), func(context.Context) error { return context.Canceled }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if b.Counts().TotalFailures != 0 {
		t.Fatalf("expected 0 failures for canceled ctx, got %d", b.Counts().TotalFailures)
	}

	failErr := errors.New("upstream 500")
	for i := 0; i < 3; i++ {
		if err := b.Execute(context.Background(), func(context.Context) error { return failErr }); !errors.Is(err, failErr) {
			t.Fatalf("attempt %d: got %v", i, err)
		}
	}
	if b.State() != StateOpen {
		t.Fatalf("got %v, want open", b.State())
	}

	// Open breaker rejects immediately.
	if err := b.Execute(context.Background(), func(context.Context) error { return nil }); !errors.Is(err, core.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// Advance past OpenTimeout -> half-open.
	clk.Advance(10 * time.Second)
	if b.State() != StateHalfOpen {
		t.Fatalf("got %v, want half-open", b.State())
	}

	// Bound half-open probes to 1 in-flight.
	done1, err := b.Allow()
	if err != nil {
		t.Fatalf("first probe Allow: %v", err)
	}
	if _, err := b.Allow(); !errors.Is(err, core.ErrCircuitOpen) {
		t.Fatalf("expected second concurrent probe rejected, got %v", err)
	}
	done1(failErr)
	if b.State() != StateOpen {
		t.Fatalf("expected reopen after failed probe, got %v", b.State())
	}

	// Recover with 2 consecutive successes.
	clk.Advance(10 * time.Second)
	if err := b.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("probe 1 failed: %v", err)
	}
	if b.State() != StateHalfOpen {
		t.Fatalf("expected half-open after 1/2 successes, got %v", b.State())
	}
	val, err := Do(context.Background(), b, func(context.Context) (string, error) { return "ok", nil })
	if err != nil || val != "ok" {
		t.Fatalf("probe 2: got (%q, %v)", val, err)
	}
	if b.State() != StateClosed {
		t.Fatalf("expected closed after 2/2 successes, got %v", b.State())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(transitions) != 5 {
		t.Fatalf("expected 5 transitions, got %v", transitions)
	}
}

func TestBreakerFailureRatioAndWindow(t *testing.T) {
	clk := newFakeClock()
	b, err := New(Config{
		FailureRatio: 0.5,
		MinRequests:  4,
		Window:       5 * time.Second,
		Clock:        clk,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 2 successes, 1 failure -> still below MinRequests=4.
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	if b.State() != StateClosed {
		t.Fatal("expected closed below min requests")
	}

	// Advance window -> counts reset.
	clk.Advance(6 * time.Second)
	if b.Counts().Requests != 0 {
		t.Fatalf("expected counts reset after window, got %+v", b.Counts())
	}

	// 2 successes + 2 failures = 50% >= 0.5 with MinRequests=4 -> open.
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	if b.State() != StateOpen {
		t.Fatalf("expected open on 50%% failure ratio, got %v", b.State())
	}
}

func TestBreakerInvalidConfigAndConcurrentStress(t *testing.T) {
	if _, err := New(Config{FailureRatio: 1.5}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if _, err := New(Config{OpenTimeout: -time.Second}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if _, err := New(Config{Window: -time.Second}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}

	b, err := New(Config{FailureThreshold: 10, OpenTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var wg sync.WaitGroup
	var okCount atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				err := b.Execute(context.Background(), func(context.Context) error {
					if (id+j)%5 == 0 {
						return errors.New("err")
					}
					return nil
				})
				if err == nil {
					okCount.Add(1)
				}
			}
		}(i)
	}
	wg.Wait()
	if okCount.Load() == 0 {
		t.Fatal("expected at least some successful executions")
	}
}

func TestBreakerPanicRecordsFailure(t *testing.T) {
	b, err := New(Config{FailureThreshold: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_ = b.Execute(context.Background(), func(context.Context) error {
			panic("boom")
		})
	}()
	if b.State() != StateOpen {
		t.Fatalf("expected open after panic, got %v", b.State())
	}
}
