// Package breaker implements a thread-safe finite state circuit breaker
// supporting consecutive failure thresholds, failure ratios, periodic tumbling
// count windows, bounded half-open probes, and state change callbacks.
package breaker

import (
	"context"
	"errors"
	"math"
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
	Requests             uint64
	TotalSuccesses       uint64
	TotalFailures        uint64
	ConsecutiveSuccesses uint64
	ConsecutiveFailures  uint64
}

// Config configures a Breaker instance.
type Config struct {
	// Name identifies this breaker in callbacks and diagnostics.
	Name string

	// FailureThreshold opens a closed breaker after this many consecutive failures.
	// Defaults to 5 when neither FailureThreshold nor FailureRatio is set.
	FailureThreshold uint64

	// FailureRatio optionally opens a closed breaker when TotalFailures/completed
	// is at least FailureRatio and completed >= MinRequests. Must be in (0, 1].
	FailureRatio float64

	// MinRequests is the minimum completed request count before FailureRatio is evaluated.
	// Defaults to 1 when FailureRatio is set and MinRequests is 0.
	MinRequests uint64

	// OpenTimeout is how long the breaker stays open before transitioning to half-open.
	// Defaults to 30s.
	OpenTimeout time.Duration

	// HalfOpenMaxProbes limits concurrent probe requests allowed in half-open state.
	// Defaults to 1.
	HalfOpenMaxProbes uint64

	// SuccessThreshold is the consecutive probe successes needed to close from half-open.
	// Defaults to 1.
	SuccessThreshold uint64

	// Window optionally resets closed-state counts periodically after this duration
	// (tumbling window). Zero disables automatic reset.
	Window time.Duration

	// IsFailure classifies whether a returned error counts as a failure.
	// Defaults to err != nil && !errors.Is(err, context.Canceled).
	// When a custom IsFailure returns false for a non-nil error other than
	// context.Canceled, it is treated as a benign success so HalfOpen can
	// close and ConsecutiveFailures resets.
	IsFailure func(err error) bool

	// OnStateChange is invoked outside the breaker mutex whenever state changes.
	OnStateChange func(name string, from, to State)

	// Clock abstracts time access. Defaults to core.RealClock{}.
	Clock core.Clock
}

// Breaker guards operations against cascading failures using Closed, Open, and
// Half-Open states.
type Breaker struct {
	cfg             Config
	customIsFailure bool

	mu               sync.Mutex
	state            State
	generation       uint64
	counts           Counts
	expiry           time.Time
	halfOpenInFlight uint64
}

// New creates and validates a new Breaker.
func New(cfg Config) (*Breaker, error) {
	if math.IsNaN(cfg.FailureRatio) || math.IsInf(cfg.FailureRatio, 0) || cfg.FailureRatio < 0 || cfg.FailureRatio > 1 {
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
	customIsFailure := cfg.IsFailure != nil
	if cfg.IsFailure == nil {
		cfg.IsFailure = defaultIsFailure
	}
	if cfg.Clock == nil {
		cfg.Clock = core.RealClock{}
	}

	b := &Breaker{
		cfg:             cfg,
		customIsFailure: customIsFailure,
		state:           StateClosed,
	}
	b.resetExpiryLocked(cfg.Clock.Now())
	return b, nil
}

func defaultIsFailure(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled)
}

// Name returns the breaker name.
func (b *Breaker) Name() string {
	if b == nil {
		return ""
	}
	return b.cfg.Name
}

// Snapshot returns a read-only point-in-time view of the effective breaker state
// and counters without mutating internal state or firing callbacks.
func (b *Breaker) Snapshot() (State, Counts) {
	if b == nil {
		return StateClosed, Counts{}
	}
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.effectiveStateLocked(now)
}

// State returns the current effective breaker state without mutating state or
// firing callbacks.
func (b *Breaker) State() State {
	state, _ := b.Snapshot()
	return state
}

// Counts returns a read-only snapshot of the current effective breaker counters.
func (b *Breaker) Counts() Counts {
	_, counts := b.Snapshot()
	return counts
}

// Allow checks whether an operation may proceed right now.
// On success it returns a done callback that must be called exactly once with
// the operation's error result. If rejected, it returns core.ErrCircuitOpen.
func (b *Breaker) Allow() (done func(err error), err error) {
	if b == nil {
		return func(error) {}, nil
	}
	done, _, err = b.allow()
	return done, err
}

type forcedFailureError struct {
	err error
}

func (e *forcedFailureError) Error() string { return e.err.Error() }
func (e *forcedFailureError) Unwrap() error { return e.err }

// ForceFailure marks err as an unconditional breaker failure even when
// a custom Config.IsFailure allowlist is configured.
func ForceFailure(err error) error {
	if err == nil {
		return nil
	}
	return &forcedFailureError{err: err}
}

type ignoredError struct {
	err error
}

func (e *ignoredError) Error() string { return e.err.Error() }
func (e *ignoredError) Unwrap() error { return e.err }

// Ignore marks err as neutral for breaker accounting even when a custom
// Config.IsFailure is configured: half-open probe slots are released without
// recording a success or failure.
func Ignore(err error) error {
	if err == nil {
		return nil
	}
	return &ignoredError{err: err}
}

func (b *Breaker) allow() (done func(err error), fail func(), err error) {
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	state, cb := b.currentStateLocked(now)
	if state == StateOpen {
		b.mu.Unlock()
		if cb != nil {
			cb()
		}
		return nil, nil, core.ErrCircuitOpen
	}
	if state == StateHalfOpen {
		if b.halfOpenInFlight >= b.cfg.HalfOpenMaxProbes {
			b.mu.Unlock()
			if cb != nil {
				cb()
			}
			return nil, nil, core.ErrCircuitOpen
		}
		b.halfOpenInFlight++
	}
	gen := b.generation
	b.counts.Requests++
	b.mu.Unlock()
	if cb != nil {
		func() {
			cbDone := false
			defer func() {
				r := recover()
				if !cbDone && state == StateHalfOpen {
					b.mu.Lock()
					if gen == b.generation && b.halfOpenInFlight > 0 {
						b.halfOpenInFlight--
					}
					b.mu.Unlock()
				}
				if r != nil {
					panic(r)
				}
			}()
			cb()
			cbDone = true
		}()
	}

	var once sync.Once
	done = func(opErr error) {
		once.Do(func() {
			b.afterRequest(gen, state == StateHalfOpen, opErr, false)
		})
	}
	fail = func() {
		once.Do(func() {
			b.afterRequest(gen, state == StateHalfOpen, nil, true)
		})
	}
	return done, fail, nil
}

// Execute runs fn if the breaker allows it and records the outcome.
// Panics inside fn are unconditionally recorded as failures and re-panicked.
func (b *Breaker) Execute(ctx context.Context, fn func(context.Context) error) error {
	if b == nil {
		return fn(ctx)
	}
	done, fail, err := b.allow()
	if err != nil {
		return err
	}

	completed := false
	defer func() {
		r := recover()
		if !completed {
			fail() // also covers runtime.Goexit, where recover() is nil
		}
		if r != nil {
			panic(r)
		}
	}()

	err = fn(ctx)
	completed = true
	done(err)
	return err
}

// Do runs fn through breaker b and returns its typed value.
// Panics inside fn are unconditionally recorded as failures and re-panicked.
func Do[T any](ctx context.Context, b *Breaker, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if b == nil {
		return fn(ctx)
	}
	done, fail, err := b.allow()
	if err != nil {
		return zero, err
	}

	completed := false
	defer func() {
		r := recover()
		if !completed {
			fail() // also covers runtime.Goexit, where recover() is nil
		}
		if r != nil {
			panic(r)
		}
	}()

	val, err := fn(ctx)
	completed = true
	done(err)
	return val, err
}

func (b *Breaker) afterRequest(gen uint64, wasHalfOpen bool, opErr error, forceFailure bool) {
	now := b.cfg.Clock.Now()
	var ff *forcedFailureError
	isFailure := forceFailure || errors.As(opErr, &ff)
	var ign *ignoredError
	ignored := !isFailure && errors.As(opErr, &ign)

	var (
		hasPanic bool
		panicVal any
	)
	if !isFailure && !ignored {
		func() {
			classified := false
			defer func() {
				r := recover()
				if r != nil {
					hasPanic = true
					panicVal = r
					isFailure = true
				} else if !classified {
					// runtime.Goexit inside IsFailure: record a failure now,
					// since execution will not return to this function.
					b.recordOutcome(gen, wasHalfOpen, opErr, true, false, now)
				}
			}()
			isFailure = b.cfg.IsFailure(opErr)
			classified = true
		}()
	}

	b.recordOutcome(gen, wasHalfOpen, opErr, isFailure, ignored, now)
	if hasPanic {
		panic(panicVal)
	}
}

func (b *Breaker) recordOutcome(gen uint64, wasHalfOpen bool, opErr error, isFailure, ignored bool, now time.Time) {
	b.mu.Lock()
	// Roll over an expired closed-state window before the generation check.
	if b.state == StateClosed && !b.expiry.IsZero() && !now.Before(b.expiry) {
		b.toNewGenerationLocked(now)
	}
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
	} else if !ignored && (opErr == nil || (b.customIsFailure && !errors.Is(opErr, context.Canceled))) {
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
	if b.cfg.FailureRatio > 0 {
		completed := b.counts.TotalSuccesses + b.counts.TotalFailures
		if completed >= b.cfg.MinRequests {
			ratio := float64(b.counts.TotalFailures) / float64(completed)
			if ratio >= b.cfg.FailureRatio {
				return true
			}
		}
	}
	return false
}

func (b *Breaker) effectiveStateLocked(now time.Time) (State, Counts) {
	switch b.state {
	case StateClosed:
		if !b.expiry.IsZero() && !now.Before(b.expiry) {
			return StateClosed, Counts{}
		}
	case StateOpen:
		if !b.expiry.IsZero() && !now.Before(b.expiry) {
			return StateHalfOpen, Counts{}
		}
	}
	return b.state, b.counts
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
