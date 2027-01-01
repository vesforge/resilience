// Package throttle implements Google SRE client-side adaptive throttling
// backed by a sliding ring-buffer time window.
package throttle

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/vesforge/resilience/core"
)

type bucket struct {
	requests int64
	accepts  int64
}

// Config configures an Adaptive throttler.
type Config struct {
	// Name identifies this throttler in callbacks and diagnostics.
	Name string

	// K controls aggressiveness (Google SRE recommends ~2.0). Must be > 1.0.
	// Defaults to 2.0.
	K float64

	// Window is the total sliding window length. Defaults to 10s.
	Window time.Duration

	// Buckets is the number of ring-buffer slices inside Window. Defaults to 10.
	Buckets int

	// MinRequests prevents dropping traffic before the window has enough samples.
	// Defaults to 10.
	MinRequests int64

	// Clock abstracts time access. Defaults to core.RealClock{}.
	Clock core.Clock

	// RandFloat64 returns a float in [0.0, 1.0). Defaults to math/rand/v2.Float64.
	RandFloat64 func() float64

	// OnDrop is invoked outside the lock when a request is dropped locally.
	OnDrop func(name string, dropProb float64)
}

// Adaptive implements client-side adaptive throttling using:
//
//	p = max(0, (requests - K * accepts) / (requests + 1))
type Adaptive struct {
	cfg        Config
	bucketSize time.Duration

	mu          sync.Mutex
	buckets     []bucket
	currentIdx  int
	bucketSeq   uint64
	lastAdvance time.Time
}

// New creates and validates an Adaptive throttler.
func New(cfg Config) (*Adaptive, error) {
	if math.IsNaN(cfg.K) || math.IsInf(cfg.K, 0) || cfg.K < 0 || (cfg.K > 0 && cfg.K <= 1.0) {
		return nil, core.InvalidConfigf("throttle K must be > 1.0, got %v", cfg.K)
	}
	if cfg.Window < 0 {
		return nil, core.InvalidConfigf("throttle window must be non-negative")
	}
	if cfg.Buckets < 0 {
		return nil, core.InvalidConfigf("throttle buckets must be non-negative")
	}
	if cfg.MinRequests < 0 {
		return nil, core.InvalidConfigf("throttle min requests must be non-negative")
	}
	if cfg.K == 0 {
		cfg.K = 2.0
	}
	if cfg.Window == 0 {
		cfg.Window = 10 * time.Second
	}
	if cfg.Buckets == 0 {
		cfg.Buckets = 10
	}
	if cfg.MinRequests == 0 {
		cfg.MinRequests = 10
	}
	if cfg.Clock == nil {
		cfg.Clock = core.RealClock{}
	}
	if cfg.RandFloat64 == nil {
		cfg.RandFloat64 = rand.Float64
	}

	bucketSize := cfg.Window / time.Duration(cfg.Buckets)
	if bucketSize <= 0 {
		return nil, core.InvalidConfigf("throttle window (%v) / buckets (%d) must be positive", cfg.Window, cfg.Buckets)
	}

	return &Adaptive{
		cfg:         cfg,
		bucketSize:  bucketSize,
		buckets:     make([]bucket, cfg.Buckets),
		bucketSeq:   1,
		lastAdvance: cfg.Clock.Now(),
	}, nil
}

// Name returns the throttler name.
func (a *Adaptive) Name() string {
	if a == nil {
		return ""
	}
	return a.cfg.Name
}

// Allow evaluates whether a request should proceed and records it in the window.
// When false is returned, the caller must not invoke the backend or Record.
func (a *Adaptive) Allow() bool {
	_, ok := a.AllowToken()
	return ok
}

// AllowToken evaluates whether a request should proceed and returns a bucket token
// so UnrecordToken can roll back the exact bucket that recorded the request.
func (a *Adaptive) AllowToken() (uint64, bool) {
	if a == nil {
		return 0, true
	}
	now := a.cfg.Clock.Now()
	a.mu.Lock()
	a.advanceLocked(now)
	reqs, accepts := a.totalsLocked()
	prob := a.probability(reqs, accepts)
	if prob <= 0 {
		a.buckets[a.currentIdx].requests++
		tok := a.bucketSeq
		a.mu.Unlock()
		return tok, true
	}
	a.mu.Unlock()

	// Call RNG outside the mutex to prevent contention or deadlock with custom hooks.
	dropped := a.cfg.RandFloat64() < prob

	a.mu.Lock()
	a.advanceLocked(now)
	a.buckets[a.currentIdx].requests++
	tok := a.bucketSeq
	cb := a.cfg.OnDrop
	name := a.cfg.Name
	a.mu.Unlock()

	if dropped && cb != nil {
		cb(name, prob)
	}
	if dropped {
		return 0, false
	}
	return tok, true
}

// Record records whether an allowed request was accepted by the backend.
func (a *Adaptive) Record(accepted bool) {
	if a == nil || !accepted {
		return
	}
	now := a.cfg.Clock.Now()
	a.mu.Lock()
	a.advanceLocked(now)
	a.buckets[a.currentIdx].accepts++
	a.mu.Unlock()
}

// Unrecord removes one previously allowed request from the window when it
// aborted locally (for example due to context.Canceled or bulkhead saturation)
// so it is not counted as a backend rejection.
func (a *Adaptive) Unrecord() {
	if a == nil {
		return
	}
	now := a.cfg.Clock.Now()
	a.mu.Lock()
	a.advanceLocked(now)
	for i := 0; i < len(a.buckets); i++ {
		idx := (a.currentIdx - i + len(a.buckets)) % len(a.buckets)
		if a.buckets[idx].requests > 0 {
			a.buckets[idx].requests--
			break
		}
	}
	a.mu.Unlock()
}

// DropProbability returns the current local rejection probability in [0, 1].
func (a *Adaptive) DropProbability() float64 {
	if a == nil {
		return 0
	}
	now := a.cfg.Clock.Now()
	a.mu.Lock()
	a.advanceLocked(now)
	reqs, accepts := a.totalsLocked()
	a.mu.Unlock()
	return a.probability(reqs, accepts)
}

// UnrecordToken removes one previously allowed request from the exact bucket
// identified by token if that bucket is still inside the active window.
func (a *Adaptive) UnrecordToken(token uint64) {
	if a == nil || token == 0 {
		return
	}
	now := a.cfg.Clock.Now()
	a.mu.Lock()
	a.advanceLocked(now)
	n := uint64(len(a.buckets))
	if token <= a.bucketSeq && a.bucketSeq-token < n {
		stepsBack := int(a.bucketSeq - token)
		idx := (a.currentIdx - stepsBack + len(a.buckets)) % len(a.buckets)
		if a.buckets[idx].requests > 0 {
			a.buckets[idx].requests--
		}
	}
	a.mu.Unlock()
}

// Execute runs fn if allowed by the adaptive throttler and records its result.
func (a *Adaptive) Execute(ctx context.Context, fn func(context.Context) error) error {
	if a == nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tok, ok := a.AllowToken()
	if !ok {
		return core.ErrThrottled
	}
	err := fn(ctx)
	if errors.Is(err, context.Canceled) {
		a.UnrecordToken(tok)
		return err
	}
	a.Record(err == nil)
	return err
}

// Do executes fn through adaptive throttler a and returns its typed value.
func Do[T any](ctx context.Context, a *Adaptive, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if a == nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	tok, ok := a.AllowToken()
	if !ok {
		return zero, core.ErrThrottled
	}
	val, err := fn(ctx)
	if errors.Is(err, context.Canceled) {
		a.UnrecordToken(tok)
		return zero, err
	}
	a.Record(err == nil)
	return val, err
}

func (a *Adaptive) probability(reqs, accepts int64) float64 {
	if reqs < a.cfg.MinRequests {
		return 0
	}
	numerator := float64(reqs) - a.cfg.K*float64(accepts)
	if numerator <= 0 {
		return 0
	}
	p := numerator / float64(reqs+1)
	if p > 1 {
		return 1
	}
	return p
}

func (a *Adaptive) advanceLocked(now time.Time) {
	if !now.After(a.lastAdvance) {
		return
	}
	steps := int64(now.Sub(a.lastAdvance) / a.bucketSize)
	if steps <= 0 {
		return
	}
	if steps >= int64(len(a.buckets)) {
		for i := range a.buckets {
			a.buckets[i] = bucket{}
		}
		a.currentIdx = 0
		a.bucketSeq += uint64(steps)
		a.lastAdvance = now
		return
	}
	for i := int64(0); i < steps; i++ {
		a.currentIdx = (a.currentIdx + 1) % len(a.buckets)
		a.buckets[a.currentIdx] = bucket{}
		a.bucketSeq++
	}
	a.lastAdvance = a.lastAdvance.Add(time.Duration(steps) * a.bucketSize)
}

func (a *Adaptive) totalsLocked() (reqs, accepts int64) {
	for _, b := range a.buckets {
		reqs += b.requests
		accepts += b.accepts
	}
	return reqs, accepts
}
