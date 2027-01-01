package hedge

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHugeMaxHedgesDoesNotAllocateHugeChannel(t *testing.T) {
	h, err := New(Config{Delay: time.Hour, MaxHedges: 1 << 50})
	if err != nil {
		t.Fatal(err)
	}
	v, err := Do(context.Background(), h, func(context.Context) (int, error) { return 7, nil })
	if err != nil || v != 7 {
		t.Fatalf("v=%d err=%v", v, err)
	}
}

func TestMoreThanEightHedgesDrainWithoutDeadlock(t *testing.T) {
	h, err := New(Config{Delay: time.Millisecond, MaxHedges: 12})
	if err != nil {
		t.Fatal(err)
	}
	var started atomic.Int32
	var wg sync.WaitGroup
	allLaunched := make(chan struct{})
	var closeOnce sync.Once

	v, err := Do(context.Background(), h, func(ctx context.Context) (int, error) {
		wg.Add(1)
		defer wg.Done()
		n := started.Add(1)
		if n == 11 {
			closeOnce.Do(func() { close(allLaunched) })
			return 11, nil
		}
		select {
		case <-allLaunched:
			return int(n), nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	})
	if err != nil || v < 1 || started.Load() < 11 {
		t.Fatalf("v=%d err=%v started=%d", v, err, started.Load())
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("straggler goroutines blocked on capped results channel")
	}
}
