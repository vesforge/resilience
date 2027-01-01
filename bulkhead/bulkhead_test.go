package bulkhead

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/resilience/core"
)

func TestBulkheadFailFastAndDoubleRelease(t *testing.T) {
	var rejected atomic.Int32
	b, err := New(Config{
		Name:          "db",
		MaxConcurrent: 2,
		OnReject:      func(_ string) { rejected.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r1, err := b.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	r2, err := b.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}
	if b.InFlight() != 2 || b.Capacity() != 2 {
		t.Fatalf("got inFlight=%d cap=%d, want 2/2", b.InFlight(), b.Capacity())
	}

	if _, err := b.Acquire(context.Background()); !errors.Is(err, core.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}
	if rejected.Load() != 1 {
		t.Fatalf("expected 1 rejection, got %d", rejected.Load())
	}

	// Double release must be idempotent.
	r1()
	r1()
	if b.InFlight() != 1 {
		t.Fatalf("expected 1 in-flight after double release, got %d", b.InFlight())
	}
	r2()
	if b.InFlight() != 0 {
		t.Fatalf("expected 0 in-flight, got %d", b.InFlight())
	}
}

func TestBulkheadMaxWaitAndCancel(t *testing.T) {
	b, err := New(Config{
		MaxConcurrent: 1,
		MaxWait:       80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	release, err := b.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// Wait expires when slot stays occupied.
	if _, err := b.Acquire(context.Background()); !errors.Is(err, core.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull after wait timeout, got %v", err)
	}

	// Release mid-wait allows queued caller to succeed.
	go func() {
		time.Sleep(20 * time.Millisecond)
		release()
	}()
	val, err := Do(context.Background(), b, func(context.Context) (int, error) { return 7, nil })
	if err != nil || val != 7 {
		t.Fatalf("Do: got (%d, %v)", val, err)
	}

	// Context cancellation aborts wait.
	r2, _ := b.Acquire(context.Background())
	defer r2()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	if _, err := b.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestBulkheadInvalidConfigAndStress(t *testing.T) {
	if _, err := New(Config{MaxConcurrent: 0}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if _, err := New(Config{MaxConcurrent: 1, MaxWait: -time.Millisecond}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}

	b, err := New(Config{MaxConcurrent: 3, MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var cur, peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = b.Execute(context.Background(), func(context.Context) error {
				n := cur.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				time.Sleep(5 * time.Millisecond)
				cur.Add(-1)
				return nil
			})
		}()
	}
	wg.Wait()
	if peak.Load() > 3 {
		t.Fatalf("bulkhead exceeded max concurrency: peak=%d", peak.Load())
	}
	if b.InFlight() != 0 {
		t.Fatalf("expected 0 in-flight after stress test, got %d", b.InFlight())
	}
}

func TestBulkheadTryAcquireAndNilExecute(t *testing.T) {
	var rejected atomic.Int32
	b, err := New(Config{
		MaxConcurrent: 1,
		OnReject:      func(_ string) { rejected.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	release, ok := b.TryAcquire()
	if !ok || release == nil {
		t.Fatal("expected TryAcquire to succeed")
	}
	if _, ok := b.TryAcquire(); ok {
		t.Fatal("expected second TryAcquire to fail when full")
	}
	if rejected.Load() != 1 {
		t.Fatalf("expected 1 reject callback, got %d", rejected.Load())
	}
	release()
	if b.InFlight() != 0 {
		t.Fatalf("expected 0 in-flight after release, got %d", b.InFlight())
	}

	var nilBH *Bulkhead
	called := false
	if err := nilBH.Execute(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("nil Execute failed: called=%v err=%v", called, err)
	}
	if nilBH.Name() != "" || nilBH.Capacity() != 0 || nilBH.InFlight() != 0 {
		t.Fatalf("unexpected nil Bulkhead getters: name=%q cap=%d inflight=%d", nilBH.Name(), nilBH.Capacity(), nilBH.InFlight())
	}
	if rel, ok := nilBH.TryAcquire(); !ok || rel == nil {
		t.Fatal("expected nil TryAcquire to succeed")
	} else {
		rel()
	}
	if rel, err := nilBH.Acquire(context.Background()); err != nil || rel == nil {
		t.Fatalf("expected nil Acquire to succeed, got err=%v", err)
	} else {
		rel()
	}
	if v, err := Do(context.Background(), nilBH, func(context.Context) (int, error) { return 9, nil }); err != nil || v != 9 {
		t.Fatalf("nil Do got (%d, %v)", v, err)
	}

	// Panic inside Execute releases slot.
	func() {
		defer func() { _ = recover() }()
		_ = b.Execute(context.Background(), func(context.Context) error { panic("bh boom") })
	}()
	if b.InFlight() != 0 {
		t.Fatalf("expected 0 in-flight after panic, got %d", b.InFlight())
	}
}
