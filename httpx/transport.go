// Package httpx provides a composable net/http.RoundTripper and *http.Client
// layering total timeouts, Google SRE adaptive throttling, retry policies,
// circuit breakers, bulkheads, and per-attempt timeouts.
package httpx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/retry"
	"github.com/vesforge/resilience/throttle"
	"github.com/vesforge/resilience/timeout"
)

const (
	defaultMaxReplayBodyBytes = 1 << 20 // 1 MiB
	maxDrainResponseBytes     = 64 << 10
)

// Outcome classifies an HTTP response status code for resilience policies.
type Outcome int

const (
	// OutcomeAccept treats the response as accepted by the backend (2xx, 3xx, most 4xx).
	OutcomeAccept Outcome = iota
	// OutcomeFailure treats the response as a backend failure that should not be retried.
	OutcomeFailure
	// OutcomeRetryableFailure treats the response as a transient failure eligible for retry.
	OutcomeRetryableFailure
)

// DefaultStatusClassifier classifies 408, 429, and 5xx as retryable failures
// and all other status codes as accepted.
func DefaultStatusClassifier(statusCode int) Outcome {
	if statusCode == http.StatusRequestTimeout || statusCode == http.StatusTooManyRequests || statusCode >= 500 {
		return OutcomeRetryableFailure
	}
	return OutcomeAccept
}

type config struct {
	breaker            *breaker.Breaker
	bulkhead           *bulkhead.Bulkhead
	retry              *retry.Policy
	throttle           *throttle.Adaptive
	perAttemptTimeout  time.Duration
	totalTimeout       time.Duration
	retryNonIdempotent bool
	maxReplayBodyBytes int64
	classifier         func(int) Outcome
}

// Option customizes a resilient HTTP transport.
type Option func(*config)

// WithBreaker attaches a circuit breaker around each attempt.
func WithBreaker(b *breaker.Breaker) Option {
	return func(c *config) { c.breaker = b }
}

// WithBulkhead attaches a concurrency bulkhead around each attempt.
func WithBulkhead(b *bulkhead.Bulkhead) Option {
	return func(c *config) { c.bulkhead = b }
}

// WithRetry attaches a retry policy around attempt execution.
func WithRetry(p *retry.Policy) Option {
	return func(c *config) { c.retry = p }
}

// WithThrottle attaches a Google SRE adaptive throttler outside retries.
func WithThrottle(t *throttle.Adaptive) Option {
	return func(c *config) { c.throttle = t }
}

// WithPerAttemptTimeout sets a deadline budget for each individual attempt.
func WithPerAttemptTimeout(d time.Duration) Option {
	return func(c *config) { c.perAttemptTimeout = d }
}

// WithTotalTimeout sets an overall deadline budget across all retries.
func WithTotalTimeout(d time.Duration) Option {
	return func(c *config) { c.totalTimeout = d }
}

// WithRetryNonIdempotent permits retrying POST/PATCH requests even without an
// Idempotency-Key header.
func WithRetryNonIdempotent(allow bool) Option {
	return func(c *config) { c.retryNonIdempotent = allow }
}

// WithMaxReplayBodyBytes caps how many request body bytes may be buffered in
// memory for retries when req.GetBody is nil. Defaults to 1 MiB.
func WithMaxReplayBodyBytes(n int64) Option {
	return func(c *config) {
		if n > 0 {
			c.maxReplayBodyBytes = n
		}
	}
}

// WithStatusClassifier overrides HTTP status code outcome classification.
func WithStatusClassifier(fn func(statusCode int) Outcome) Option {
	return func(c *config) {
		if fn != nil {
			c.classifier = fn
		}
	}
}

// NewTransport wraps base with the configured resilience layers ordered from
// outer to inner:
// TotalTimeout -> AdaptiveThrottle -> Retry -> CircuitBreaker -> Bulkhead -> PerAttemptTimeout -> base.
func NewTransport(base http.RoundTripper, opts ...Option) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	cfg := config{
		maxReplayBodyBytes: defaultMaxReplayBodyBytes,
		classifier:         DefaultStatusClassifier,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &transport{base: base, cfg: cfg}
}

// NewClient constructs an *http.Client backed by NewTransport(http.DefaultTransport, opts...).
func NewClient(opts ...Option) *http.Client {
	return &http.Client{
		Transport: NewTransport(http.DefaultTransport, opts...),
	}
}

type transport struct {
	base http.RoundTripper
	cfg  config
}

type statusError struct {
	resp       *http.Response
	retryAfter time.Duration
	outcome    Outcome
}

func (e *statusError) Error() string {
	return fmt.Sprintf("resilience: unexpected HTTP status %d", e.resp.StatusCode)
}

func (e *statusError) RetryAfter() time.Duration {
	return e.retryAfter
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if t.cfg.totalTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = timeout.WithBudget(ctx, t.cfg.totalTimeout)
		defer cancel()
	}

	if t.cfg.throttle != nil {
		if !t.cfg.throttle.Allow() {
			return nil, core.ErrThrottled
		}
	}

	canRetry := t.cfg.retry != nil && t.isRetryableRequest(req)
	getBody := req.GetBody
	if canRetry && req.Body != nil && getBody == nil {
		var buffered []byte
		var err error
		buffered, canRetry, err = bufferRequestBody(req, t.cfg.maxReplayBodyBytes)
		if err != nil {
			return nil, err
		}
		if canRetry {
			getBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(buffered)), nil
			}
		} else {
			req.Body = io.NopCloser(io.MultiReader(bytes.NewReader(buffered), req.Body))
		}
	}

	var resp *http.Response
	var err error
	if canRetry {
		var lastRetryableResp *http.Response
		var lastStatusOutcome Outcome
		attemptNum := 0

		resp, err = retry.Do(ctx, t.cfg.retry, func(rCtx context.Context) (*http.Response, error) {
			attemptNum++
			if lastRetryableResp != nil {
				drainAndClose(lastRetryableResp.Body)
				lastRetryableResp = nil
			}
			aReq, cloneErr := cloneAttemptRequest(rCtx, req, getBody, attemptNum)
			if cloneErr != nil {
				return nil, core.Permanent(cloneErr)
			}

			aResp, aErr := t.doAttempt(aReq)
			if aErr != nil {
				if errors.Is(aErr, core.ErrCircuitOpen) || errors.Is(aErr, core.ErrBulkheadFull) {
					return nil, core.Permanent(aErr)
				}
				return nil, aErr
			}

			outcome := t.cfg.classifier(aResp.StatusCode)
			if outcome == OutcomeRetryableFailure {
				lastRetryableResp = aResp
				lastStatusOutcome = outcome
				return nil, &statusError{
					resp:       aResp,
					retryAfter: parseRetryAfter(aResp.Header.Get("Retry-After")),
					outcome:    outcome,
				}
			}
			return aResp, nil
		})

		if err != nil {
			var se *statusError
			if errors.As(err, &se) && lastRetryableResp != nil && lastStatusOutcome == OutcomeRetryableFailure {
				// Return the final upstream HTTP response to preserve net/http semantics.
				resp = lastRetryableResp
				err = nil
			} else {
				if lastRetryableResp != nil {
					drainAndClose(lastRetryableResp.Body)
				}
				var perm *core.PermanentError
				if errors.As(err, &perm) && perm.Err != nil {
					err = perm.Err
				}
			}
		}
	} else {
		aReq, cloneErr := cloneAttemptRequest(ctx, req, getBody, 1)
		if cloneErr != nil {
			return nil, cloneErr
		}
		resp, err = t.doAttempt(aReq)
	}

	if t.cfg.throttle != nil {
		accepted := err == nil && resp != nil && t.cfg.classifier(resp.StatusCode) == OutcomeAccept
		t.cfg.throttle.Record(accepted)
	}

	if err != nil && t.cfg.totalTimeout > 0 && errors.Is(ctx.Err(), context.DeadlineExceeded) && req.Context().Err() == nil {
		return nil, fmt.Errorf("%w: %w", core.ErrTimeout, err)
	}
	return resp, err
}

func (t *transport) doAttempt(req *http.Request) (*http.Response, error) {
	run := func(ctx context.Context) (*http.Response, error) {
		attemptReq := req.WithContext(ctx)
		if t.cfg.perAttemptTimeout > 0 {
			return timeout.Do(ctx, t.cfg.perAttemptTimeout, func(tCtx context.Context) (*http.Response, error) {
				return t.base.RoundTrip(attemptReq.WithContext(tCtx))
			})
		}
		return t.base.RoundTrip(attemptReq)
	}

	runBulkhead := func(ctx context.Context) (*http.Response, error) {
		if t.cfg.bulkhead != nil {
			return bulkhead.Do(ctx, t.cfg.bulkhead, run)
		}
		return run(ctx)
	}

	if t.cfg.breaker != nil {
		done, err := t.cfg.breaker.Allow()
		if err != nil {
			return nil, err
		}
		resp, err := runBulkhead(req.Context())
		if err != nil {
			done(err)
			return nil, err
		}
		if t.cfg.classifier(resp.StatusCode) != OutcomeAccept {
			done(fmt.Errorf("resilience: upstream status %d", resp.StatusCode))
		} else {
			done(nil)
		}
		return resp, nil
	}

	return runBulkhead(req.Context())
}

func (t *transport) isRetryableRequest(req *http.Request) bool {
	if t.cfg.retryNonIdempotent {
		return true
	}
	if req.Header.Get("Idempotency-Key") != "" {
		return true
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

func bufferRequestBody(req *http.Request, limit int64) ([]byte, bool, error) {
	buf, err := io.ReadAll(io.LimitReader(req.Body, limit+1))
	if err != nil {
		_ = req.Body.Close()
		return nil, false, err
	}
	if int64(len(buf)) > limit {
		return buf, false, nil
	}
	_ = req.Body.Close()
	return buf, true, nil
}

func cloneAttemptRequest(ctx context.Context, orig *http.Request, getBody func() (io.ReadCloser, error), attempt int) (*http.Request, error) {
	cloned := orig.Clone(ctx)
	if getBody != nil && (attempt > 1 || orig.Body != nil) {
		body, err := getBody()
		if err != nil {
			return nil, err
		}
		cloned.Body = body
	}
	return cloned, nil
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainResponseBytes))
	_ = body.Close()
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs > 0 {
			return time.Duration(secs) * time.Second
		}
		return 0
	}
	if when, err := http.ParseTime(raw); err == nil {
		d := time.Until(when)
		if d > 0 {
			return d
		}
	}
	return 0
}
