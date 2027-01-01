package throttle

import (
	"context"
	"errors"
	"math"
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

func TestAdaptiveHardeningRegressions(t *testing.T) {
	// Reject NaN/Inf K and Window/Buckets <= 0.
	for _, k := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := New(Config{K: k}); !errors.Is(err, core.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for K=%v, got %v", k, err)
		}
	}
	if _, err := New(Config{Window: 5 * time.Nanosecond, Buckets: 10}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for Window/Buckets <= 0, got %v", err)
	}

	// Idle overflow across a huge jump resets buckets cleanly.
	clk := newFakeClock()
	var th *Adaptive
	th, err := New(Config{
		K:           2.0,
		Window:      10 * time.Second,
		Buckets:     10,
		MinRequests: 2,
		Clock:       clk,
		// Calling DropProbability from inside RandFloat64 proves mutex is not held.
		RandFloat64: func() float64 {
			_ = th.DropProbability()
			return 0.99
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for i := 0; i < 4; i++ {
		_ = th.Execute(context.Background(), func(context.Context) error { return errors.New("fail") })
	}
	if p := th.DropProbability(); p <= 0 {
		t.Fatalf("expected positive drop probability, got %v", p)
	}
	// Trigger RNG path outside lock (must not deadlock).
	if !th.Allow() {
		t.Fatal("expected Allow=true with rng=0.99")
	}

	// Very large idle jump resets cleanly.
	clk.Advance(100 * 365 * 24 * time.Hour)
	if p := th.DropProbability(); p != 0 {
		t.Fatalf("expected 0 drop probability after huge idle jump, got %v", p)
	}

	// Already-canceled context is rejected before Allow(); mid-flight context.Canceled is unrecorded.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := th.Execute(canceledCtx, func(context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	for i := 0; i < 5; i++ {
		_ = th.Execute(context.Background(), func(context.Context) error { return context.Canceled })
	}
	if p := th.DropProbability(); p != 0 {
		t.Fatalf("expected canceled requests not to raise drop probability, got %v", p)
	}

	// Nil receiver safety across all methods.
	var nilThrottle *Adaptive
	called := false
	if err := nilThrottle.Execute(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("nilThrottle.Execute got err=%v called=%v", err, called)
	}
	if nilThrottle.Name() != "" || !nilThrottle.Allow() || nilThrottle.DropProbability() != 0 {
		t.Fatal("unexpected nil Adaptive method results")
	}
	if tok, ok := nilThrottle.AllowToken(); tok != 0 || !ok {
		t.Fatalf("nil AllowToken got (%d, %v)", tok, ok)
	}
	nilThrottle.Record(true)
	nilThrottle.Unrecord()
	nilThrottle.UnrecordToken(1)
	if v, err := Do(context.Background(), nilThrottle, func(context.Context) (int, error) { return 3, nil }); err != nil || v != 3 {
		t.Fatalf("nil Do got (%d, %v)", v, err)
	}

	// Unrecord decrements the most recent non-empty bucket across window steps.
	thUnrec, err := New(Config{
		K:           2,
		Window:      10 * time.Second,
		Buckets:     10,
		MinRequests: 1,
		Clock:       clk,
		RandFloat64: func() float64 { return 0.99 },
	})
	if err != nil {
		t.Fatalf("New unrec: %v", err)
	}
	if !thUnrec.Allow() {
		t.Fatal("expected Allow true")
	}
	clk.Advance(time.Second)
	thUnrec.Unrecord()
	if p := thUnrec.DropProbability(); p != 0 {
		t.Fatalf("expected DropProbability 0 after Unrecord, got %v", p)
	}
}

func TestAdaptiveUnrecordTokenAcrossWindowRotation(t *testing.T) {
	clk := newFakeClock()
	th, err := New(Config{
		Name:        "rot",
		K:           2,
		Window:      10 * time.Second,
		Buckets:     10,
		MinRequests: 1,
		Clock:       clk,
		RandFloat64: func() float64 { return 0.99 },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	tok, ok := th.AllowToken()
	if !ok {
		t.Fatal("expected initial AllowToken true")
	}

	// Rotate completely past the original bucket and record active traffic in the new window.
	clk.Advance(15 * time.Second)
	for i := 0; i < 4; i++ {
		if _, ok := th.AllowToken(); !ok {
			t.Fatalf("unexpected drop at i=%d", i)
		}
		th.Record(false)
	}
	before := th.DropProbability()

	// Unrecording expired token must NOT decrement the fresh active bucket.
	th.UnrecordToken(tok)
	after := th.DropProbability()
	if after != before {
		t.Fatalf("expired UnrecordToken mutated fresh bucket: before=%v after=%v", before, after)
	}

	// Zero-value token must be ignored without mutating bucket 0.
	th.UnrecordToken(0)
	if th.DropProbability() != before {
		t.Fatalf("UnrecordToken(0) must not mutate buckets: before=%v after=%v", before, th.DropProbability())
	}

	// Dropped AllowToken returns (0, false).
	thDrop, err := New(Config{
		Name:        "drop",
		K:           2,
		Window:      10 * time.Second,
		Buckets:     10,
		MinRequests: 1,
		Clock:       clk,
		RandFloat64: func() float64 { return 0.0 },
	})
	if err != nil {
		t.Fatalf("New drop: %v", err)
	}
	if _, ok := thDrop.AllowToken(); !ok {
		t.Fatal("expected first call allowed")
	}
	if dTok, dOK := thDrop.AllowToken(); dOK || dTok != 0 {
		t.Fatalf("expected dropped AllowToken to return (0, false), got (%d, %v)", dTok, dOK)
	}
}
