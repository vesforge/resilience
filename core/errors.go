// Package core provides shared sentinel errors, error wrappers, and clock
// primitives used across all vesforge/resilience packages.
package core

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrCircuitOpen is returned when a circuit breaker refuses execution while open.
	ErrCircuitOpen = errors.New("resilience: circuit breaker is open")

	// ErrBulkheadFull is returned when a bulkhead has no available concurrency slot.
	ErrBulkheadFull = errors.New("resilience: bulkhead is full")

	// ErrTimeout is returned when a local timeout budget expires.
	ErrTimeout = errors.New("resilience: timeout budget exceeded")

	// ErrThrottled is returned when adaptive throttling drops a request locally.
	ErrThrottled = errors.New("resilience: request throttled")

	// ErrBudgetExhausted is returned when a retry or hedge budget has no tokens left.
	ErrBudgetExhausted = errors.New("resilience: retry budget exhausted")

	// ErrRetriesExhausted is returned when all retry attempts have failed.
	ErrRetriesExhausted = errors.New("resilience: retries exhausted")

	// ErrInvalidConfig is returned when a component configuration is invalid.
	ErrInvalidConfig = errors.New("resilience: invalid configuration")
)

// RetryAfterError may be implemented by errors that indicate a server-requested
// delay before the next retry attempt (for example HTTP 429/503 Retry-After).
type RetryAfterError interface {
	error
	RetryAfter() time.Duration
}

// PermanentError marks an error as non-retryable.
type PermanentError struct {
	Err error
}

// Error implements the error interface.
func (e *PermanentError) Error() string {
	if e == nil || e.Err == nil {
		return "resilience: permanent error"
	}
	return e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *PermanentError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Permanent wraps err so retry policies stop immediately without retrying.
// It returns nil when err is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	var perm *PermanentError
	if errors.As(err, &perm) {
		return err
	}
	return &PermanentError{Err: err}
}

// IsPermanent reports whether err (or any error in its chain) was wrapped with Permanent.
func IsPermanent(err error) bool {
	var perm *PermanentError
	return errors.As(err, &perm)
}

// RetryAfterDuration extracts a positive Retry-After duration from err if
// err (or any error in its chain) implements RetryAfterError.
func RetryAfterDuration(err error) (time.Duration, bool) {
	var ra RetryAfterError
	if errors.As(err, &ra) && ra != nil {
		if d := ra.RetryAfter(); d > 0 {
			return d, true
		}
	}
	return 0, false
}

// InvalidConfigf formats a configuration validation error wrapping ErrInvalidConfig.
func InvalidConfigf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidConfig, fmt.Sprintf(format, args...))
}
