// Package breaker implements a thread-safe finite state circuit breaker
// supporting consecutive failure thresholds, failure ratios, rolling count
// windows, bounded half-open probes, and state change callbacks.
package breaker

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/vesforge/resilience/core"
)

// State represents the current circuit breaker state.
type State int

const (
	// StateClosed allows all calls and tracks failures.
	StateClosed State = iota
	// StateOpen rejects all calls immediately until OpenTimeout elapses.
	StateOpen
	// StateHalfOpen allows a bounded number of probe calls to test recovery.
	StateHalfOpen
)

// String returns the human-readable state name.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Counts holds execution counters for the current breaker generation/window.
type Counts struct {
	Requests             uint32
	TotalSuccesses       uint32
	TotalFailures        uint32
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
}

// Config configures a Breaker instance.
type Config struct {
	// Name identifies this breaker in callbacks and diagnostics.
	Name string

	// FailureThreshold opens a closed breaker after this many consecutive failures.
	// Defaults to 5 when neither FailureThreshold nor FailureRatio is set.
	FailureThreshold uint32

	// FailureRatio optionally opens a closed breaker when TotalFailures/Requests
	// is at least FailureRatio and Requests >= MinRequests. Must be in (0, 1].
	FailureRatio float64

	// MinRequests is the minimum request count before FailureRatio is evaluated.
	// Defaults to 1 when FailureRatio is set and MinRequests is 0.
	MinRequests uint32

	// OpenTimeout is how long the breaker stays open before transitioning to half-open.
	// Defaults to 30s.
	OpenTimeout time.Duration

	// HalfOpenMaxProbes limits concurrent probe requests allowed in half-open state.
	// Defaults to 1.
	HalfOpenMaxProbes uint32

	// SuccessThreshold is the consecutive probe successes needed to close from half-open.
	// Defaults to 1.
	SuccessThreshold uint32

	// Window optionally resets closed-state counts periodically after this duration.
	// Zero disables automatic rolling reset.
	Window time.Duration

	// IsFailure classifies whether a returned error counts as a failure.
	// Defaults to err != nil && !errors.Is(err, context.Canceled).
	IsFailure func(err error) bool

	// OnStateChange is invoked outside the breaker mutex whenever state changes.
	OnStateChange func(name string, from, to State)

	// Clock abstracts time access. Defaults to core.RealClock{}.
	Clock core.Clock
}

// Breaker guards operations against cascading failures using Closed, Open, and
// Half-Open states.
type Breaker struct {
	cfg Config

	mu               sync.Mutex
	state            State
	generation       uint64
	counts           Counts
	expiry           time.Time
	halfOpenInFlight uint32
}

// New creates and validates a new Breaker.
func New(cfg Config) (*Breaker, error) {
	if cfg.FailureRatio < 0 || cfg.FailureRatio > 1 {
		return nil, core.InvalidConfigf("breaker failure ratio must be in [0, 1], got %v", cfg.FailureRatio)
	}
	if cfg.OpenTimeout < 0 {
		return nil, core.InvalidConfigf("breaker open timeout must be non-negative")
	}
	if cfg.Window < 0 {
		return nil, core.InvalidConfigf("breaker window must be non-negative")
	}

	if cfg.FailureThreshold == 0 && cfg.FailureRatio == 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.FailureRatio > 0 && cfg.MinRequests == 0 {
		cfg.MinRequests = 1
	}
	if cfg.OpenTimeout == 0 {
		cfg.OpenTimeout = 30 * time.Second
	}
	if cfg.HalfOpenMaxProbes == 0 {
		cfg.HalfOpenMaxProbes = 1
	}
	if cfg.SuccessThreshold == 0 {
		cfg.SuccessThreshold = 1
	}
	if cfg.IsFailure == nil {
		cfg.IsFailure = defaultIsFailure
	}
	if cfg.Clock == nil {
		cfg.Clock = core.RealClock{}
	}

	b := &Breaker{
		cfg:   cfg,
		state: StateClosed,
	}
	b.resetExpiryLocked(cfg.Clock.Now())
	return b, nil
}

func defaultIsFailure(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled)
}

// Name returns the breaker name.
func (b *Breaker) Name() string {
	return b.cfg.Name
}

// State returns the current effective breaker state, advancing Open to Half-Open
// if OpenTimeout has elapsed.
func (b *Breaker) State() State {
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	state, cb := b.currentStateLocked(now)
	b.mu.Unlock()
	if cb != nil {
		cb()
	}
	return state
}

// Counts returns a snapshot of the current breaker counters.
func (b *Breaker) Counts() Counts {
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	_, cb := b.currentStateLocked(now)
	counts := b.counts
	b.mu.Unlock()
	if cb != nil {
		cb()
	}
	return counts
}

// Allow checks whether an operation may proceed right now.
// On success it returns a done callback that must be called exactly once with
// the operation's error result. If rejected, it returns core.ErrCircuitOpen.
func (b *Breaker) Allow() (done func(err error), err error) {
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	state, cb := b.currentStateLocked(now)
	if state == StateOpen {
		b.mu.Unlock()
		if cb != nil {
			cb()
		}
		return nil, core.ErrCircuitOpen
	}
	if state == StateHalfOpen {
		if b.halfOpenInFlight >= b.cfg.HalfOpenMaxProbes {
			b.mu.Unlock()
			if cb != nil {
				cb()
			}
			return nil, core.ErrCircuitOpen
		}
		b.halfOpenInFlight++
	}
	gen := b.generation
	b.counts.Requests++
	b.mu.Unlock()
	if cb != nil {
		cb()
	}

	var once sync.Once
	return func(opErr error) {
		once.Do(func() {
			b.afterRequest(gen, state == StateHalfOpen, opErr)
		})
	}, nil
}

// Execute runs fn if the breaker allows it and records the outcome.
// Panics inside fn are recorded as failures and then re-panicked.
func (b *Breaker) Execute(ctx context.Context, fn func(context.Context) error) error {
	done, err := b.Allow()
	if err != nil {
		return err
	}

	defer func() {
		if r := recover(); r != nil {
			done(errors.New("resilience: panic in circuit breaker execution"))
			panic(r)
		}
	}()

	err = fn(ctx)
	done(err)
	return err
}

// Do runs fn through breaker b and returns its typed value.
func Do[T any](ctx context.Context, b *Breaker, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if b == nil {
		return fn(ctx)
	}
	done, err := b.Allow()
	if err != nil {
		return zero, err
	}

	defer func() {
		if r := recover(); r != nil {
			done(errors.New("resilience: panic in circuit breaker execution"))
			panic(r)
		}
	}()

	val, err := fn(ctx)
	done(err)
	return val, err
}

func (b *Breaker) afterRequest(gen uint64, wasHalfOpen bool, opErr error) {
	now := b.cfg.Clock.Now()
	isFailure := b.cfg.IsFailure(opErr)

	b.mu.Lock()
	// Always release half-open probe slot if still in the same generation.
	if wasHalfOpen && gen == b.generation && b.halfOpenInFlight > 0 {
		b.halfOpenInFlight--
	}

	var cb func()
	if gen != b.generation {
		b.mu.Unlock()
		return
	}

	if isFailure {
		b.counts.TotalFailures++
		b.counts.ConsecutiveFailures++
		b.counts.ConsecutiveSuccesses = 0
		switch b.state {
		case StateClosed:
			if b.shouldTripLocked() {
				cb = b.setStateLocked(StateOpen, now)
			}
		case StateHalfOpen:
			cb = b.setStateLocked(StateOpen, now)
		}
	} else if opErr == nil {
		b.counts.TotalSuccesses++
		b.counts.ConsecutiveSuccesses++
		b.counts.ConsecutiveFailures = 0
		if b.state == StateHalfOpen && b.counts.ConsecutiveSuccesses >= b.cfg.SuccessThreshold {
			cb = b.setStateLocked(StateClosed, now)
		}
	}
	b.mu.Unlock()

	if cb != nil {
		cb()
	}
}

func (b *Breaker) shouldTripLocked() bool {
	if b.cfg.FailureThreshold > 0 && b.counts.ConsecutiveFailures >= b.cfg.FailureThreshold {
		return true
	}
	if b.cfg.FailureRatio > 0 && b.counts.Requests >= b.cfg.MinRequests {
		ratio := float64(b.counts.TotalFailures) / float64(b.counts.Requests)
		if ratio >= b.cfg.FailureRatio {
			return true
		}
	}
	return false
}

func (b *Breaker) currentStateLocked(now time.Time) (State, func()) {
	switch b.state {
	case StateClosed:
		if !b.expiry.IsZero() && !now.Before(b.expiry) {
			b.toNewGenerationLocked(now)
		}
	case StateOpen:
		if !b.expiry.IsZero() && !now.Before(b.expiry) {
			return StateHalfOpen, b.setStateLocked(StateHalfOpen, now)
		}
	}
	return b.state, nil
}

func (b *Breaker) setStateLocked(next State, now time.Time) func() {
	if b.state == next {
		return nil
	}
	prev := b.state
	b.state = next
	b.toNewGenerationLocked(now)
	if b.cfg.OnStateChange == nil {
		return nil
	}
	name := b.cfg.Name
	fn := b.cfg.OnStateChange
	return func() {
		fn(name, prev, next)
	}
}

func (b *Breaker) toNewGenerationLocked(now time.Time) {
	b.generation++
	b.counts = Counts{}
	b.halfOpenInFlight = 0
	b.resetExpiryLocked(now)
}

func (b *Breaker) resetExpiryLocked(now time.Time) {
	switch b.state {
	case StateClosed:
		if b.cfg.Window > 0 {
			b.expiry = now.Add(b.cfg.Window)
		} else {
			b.expiry = time.Time{}
		}
	case StateOpen:
		b.expiry = now.Add(b.cfg.OpenTimeout)
	default:
		b.expiry = time.Time{}
	}
}
