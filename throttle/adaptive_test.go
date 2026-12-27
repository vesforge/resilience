package throttle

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

func TestAdaptiveHealthyWarmupDropAndDecay(t *testing.T) {
	clk := newFakeClock()
	var dropped atomic.Int32
	th, err := New(Config{
		Name:        "search",
		K:           2.0,
		Window:      10 * time.Second,
		Buckets:     10,
		MinRequests: 10,
		Clock:       clk,
		RandFloat64: func() float64 { return 0.1 },
		OnDrop:      func(_ string, _ float64) { dropped.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Healthy traffic never drops.
	for i := 0; i < 20; i++ {
		if err := th.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
			t.Fatalf("healthy request %d dropped: %v", i, err)
		}
	}
	if p := th.DropProbability(); p != 0 {
		t.Fatalf("expected drop probability 0 when healthy, got %v", p)
	}

	// Advance full window to clear healthy accepts, then inject failures.
	clk.Advance(11 * time.Second)
	// Below MinRequests=10 -> no drops during warm-up.
	for i := 0; i < 9; i++ {
		_ = th.Execute(context.Background(), func(context.Context) error { return errors.New("503") })
	}
	if p := th.DropProbability(); p != 0 {
		t.Fatalf("expected 0 drop prob during warmup, got %v", p)
	}

	// 10th request hits MinRequests with 0 accepts -> next request drops.
	_ = th.Execute(context.Background(), func(context.Context) error { return errors.New("503") })
	if p := th.DropProbability(); p <= 0.5 {
		t.Fatalf("expected high drop probability, got %v", p)
	}

	val, err := Do(context.Background(), th, func(context.Context) (string, error) { return "x", nil })
	if !errors.Is(err, core.ErrThrottled) || val != "" {
		t.Fatalf("expected ErrThrottled, got (%q, %v)", val, err)
	}
	if dropped.Load() != 1 {
		t.Fatalf("expected 1 drop callback, got %d", dropped.Load())
	}

	// After full window decay, probability resets to 0.
	clk.Advance(11 * time.Second)
	if p := th.DropProbability(); p != 0 {
		t.Fatalf("expected 0 drop probability after decay, got %v", p)
	}
}

func TestAdaptiveInvalidConfigAndStress(t *testing.T) {
	if _, err := New(Config{K: 1.0}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for K=1.0, got %v", err)
	}
	if _, err := New(Config{Window: -time.Second}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for negative window, got %v", err)
	}

	th, err := New(Config{MinRequests: 5})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = th.Execute(context.Background(), func(context.Context) error {
					if (id+j)%2 == 0 {
						return errors.New("err")
					}
					return nil
				})
			}
		}(i)
	}
	wg.Wait()
}
