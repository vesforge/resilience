// Package bulkhead isolates concurrent work using a bounded semaphore with
// optional wait timeouts and idempotent slot release.
package bulkhead

import (
	"context"
	"sync"
	"time"

	"github.com/vesforge/resilience/core"
)

// Config configures a Bulkhead instance.
type Config struct {
	// Name identifies this bulkhead in callbacks and diagnostics.
	Name string

	// MaxConcurrent is the maximum number of concurrent executions allowed.
	// Must be greater than zero.
	MaxConcurrent int

	// MaxWait bounds how long Acquire waits for a free slot when saturated.
	// Zero means fail fast with core.ErrBulkheadFull.
	MaxWait time.Duration

	// OnReject is invoked whenever Acquire rejects due to saturation or wait timeout.
	OnReject func(name string)
}

// Bulkhead limits concurrent execution using a buffered channel semaphore.
type Bulkhead struct {
	cfg Config
	sem chan struct{}
}

// New creates and validates a Bulkhead.
func New(cfg Config) (*Bulkhead, error) {
	if cfg.MaxConcurrent <= 0 {
		return nil, core.InvalidConfigf("bulkhead max concurrent must be > 0, got %d", cfg.MaxConcurrent)
	}
	if cfg.MaxWait < 0 {
		return nil, core.InvalidConfigf("bulkhead max wait must be non-negative")
	}
	return &Bulkhead{
		cfg: cfg,
		sem: make(chan struct{}, cfg.MaxConcurrent),
	}, nil
}

// Name returns the bulkhead name.
func (b *Bulkhead) Name() string {
	if b == nil {
		return ""
	}
	return b.cfg.Name
}

// Capacity returns the maximum allowed concurrency.
func (b *Bulkhead) Capacity() int {
	if b == nil {
		return 0
	}
	return cap(b.sem)
}

// InFlight returns the number of currently acquired slots.
func (b *Bulkhead) InFlight() int {
	if b == nil {
		return 0
	}
	return len(b.sem)
}

// TryAcquire attempts to claim a concurrency slot without waiting.
// When ok is true, the returned release function is idempotent.
func (b *Bulkhead) TryAcquire() (release func(), ok bool) {
	if b == nil {
		return func() {}, true
	}
	select {
	case b.sem <- struct{}{}:
		return b.makeRelease(), true
	default:
		b.notifyReject()
		return nil, false
	}
}

// Acquire claims a concurrency slot, waiting up to MaxWait if configured.
// The returned release function is idempotent and safe to call multiple times.
func (b *Bulkhead) Acquire(ctx context.Context) (release func(), err error) {
	// Fast path: check cancellation first, then try non-blocking acquire.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil {
		return func() {}, nil
	}
	select {
	case b.sem <- struct{}{}:
		return b.makeRelease(), nil
	default:
	}

	if b.cfg.MaxWait == 0 {
		b.notifyReject()
		return nil, core.ErrBulkheadFull
	}

	timer := time.NewTimer(b.cfg.MaxWait)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	select {
	case b.sem <- struct{}{}:
		return b.makeRelease(), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		b.notifyReject()
		return nil, core.ErrBulkheadFull
	}
}

func (b *Bulkhead) makeRelease() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			<-b.sem
		})
	}
}

func (b *Bulkhead) notifyReject() {
	if b.cfg.OnReject != nil {
		b.cfg.OnReject(b.cfg.Name)
	}
}

// Execute acquires a slot, runs fn, and releases the slot on return or panic.
func (b *Bulkhead) Execute(ctx context.Context, fn func(context.Context) error) error {
	if b == nil {
		return fn(ctx)
	}
	release, err := b.Acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	return fn(ctx)
}

// Do executes fn guarded by bulkhead b and returns its typed value.
func Do[T any](ctx context.Context, b *Bulkhead, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if b == nil {
		return fn(ctx)
	}
	release, err := b.Acquire(ctx)
	if err != nil {
		return zero, err
	}
	defer release()
	return fn(ctx)
}
