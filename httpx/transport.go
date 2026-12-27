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
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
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
	// OutcomeRetryableAccept retries the response without recording a circuit breaker
	// or throttle failure (useful for per-tenant HTTP 429 responses).
	OutcomeRetryableAccept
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
// TotalTimeout -> AdaptiveThrottle -> Retry -> Bulkhead -> CircuitBreaker -> PerAttemptTimeout -> base.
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

type multiReadCloser struct {
	io.Reader
	io.Closer
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	once   sync.Once
	cancel func()
}

func (c *cancelOnCloseReadCloser) Close() error {
	defer c.once.Do(c.cancel)
	return c.ReadCloser.Close()
}

func wrapBodyCancel(body io.ReadCloser, cancel func()) io.ReadCloser {
	if cancel == nil {
		return body
	}
	if body == nil || body == http.NoBody {
		cancel()
		return body
	}
	return &cancelOnCloseReadCloser{
		ReadCloser: body,
		cancel:     cancel,
	}
}

func closeBody(body io.ReadCloser) {
	if body != nil && body != http.NoBody {
		_ = body.Close()
	}
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	origBody := req.Body
	parentCtx := req.Context()
	ctx := parentCtx
	var totalCancel context.CancelFunc
	totalTightened := false
	if t.cfg.totalTimeout > 0 {
		parentDeadline, hasParentDeadline := parentCtx.Deadline()
		ctx, totalCancel = timeout.WithBudget(parentCtx, t.cfg.totalTimeout)
		if ctxDeadline, ok := ctx.Deadline(); ok {
			totalTightened = !hasParentDeadline || ctxDeadline.Before(parentDeadline)
		}
	}
	cancelTotal := func() {
		if totalCancel != nil {
			totalCancel()
		}
	}
	transferred := false
	defer func() {
		if !transferred {
			cancelTotal()
		}
	}()

	if err := ctx.Err(); err != nil {
		closeBody(origBody)
		cancelTotal()
		if t.cfg.totalTimeout > 0 && (totalTightened || errors.Is(context.Cause(ctx), core.ErrTimeout)) &&
			errors.Is(context.Cause(ctx), core.ErrTimeout) && parentCtx.Err() == nil {
			return nil, core.ErrTimeout
		}
		return nil, err
	}

	if t.cfg.throttle != nil {
		if !t.cfg.throttle.Allow() {
			closeBody(origBody)
			cancelTotal()
			return nil, core.ErrThrottled
		}
	}

	canRetry := t.cfg.retry != nil && t.isRetryableRequest(req)
	getBody := req.GetBody
	attemptBody := origBody
	if canRetry && origBody != nil && origBody != http.NoBody && getBody == nil {
		var buffered []byte
		var err error
		buffered, canRetry, err = bufferRequestBody(origBody, t.cfg.maxReplayBodyBytes)
		if err != nil {
			if t.cfg.throttle != nil {
				t.cfg.throttle.Unrecord()
			}
			cancelTotal()
			return nil, err
		}
		if canRetry {
			attemptBody = nil
			getBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(buffered)), nil
			}
		} else {
			attemptBody = multiReadCloser{
				Reader: io.MultiReader(bytes.NewReader(buffered), origBody),
				Closer: origBody,
			}
		}
	} else if canRetry && getBody != nil && origBody != nil && origBody != http.NoBody {
		// origBody is superseded by getBody(); close it to avoid leaking resources.
		closeBody(origBody)
		attemptBody = nil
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
			aReq, cloneErr := cloneAttemptRequest(rCtx, req, attemptBody, getBody, attemptNum)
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
			if outcome == OutcomeRetryableFailure || outcome == OutcomeRetryableAccept {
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
			if !errors.Is(err, context.DeadlineExceeded) && errors.As(err, &se) && lastRetryableResp != nil &&
				(lastStatusOutcome == OutcomeRetryableFailure || lastStatusOutcome == OutcomeRetryableAccept) {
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
		aReq, cloneErr := cloneAttemptRequest(ctx, req, attemptBody, nil, 1)
		if cloneErr != nil {
			closeBody(attemptBody)
			if t.cfg.throttle != nil {
				t.cfg.throttle.Unrecord()
			}
			cancelTotal()
			return nil, cloneErr
		}
		resp, err = t.doAttempt(aReq)
	}

	if t.cfg.throttle != nil {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, core.ErrBulkheadFull):
			t.cfg.throttle.Unrecord()
		case err == nil && resp != nil:
			outcome := t.cfg.classifier(resp.StatusCode)
			t.cfg.throttle.Record(outcome == OutcomeAccept || outcome == OutcomeRetryableAccept)
		default:
			t.cfg.throttle.Record(false)
		}
	}

	if err != nil {
		cancelTotal()
		if t.cfg.totalTimeout > 0 && (totalTightened || errors.Is(context.Cause(ctx), core.ErrTimeout)) &&
			!errors.Is(err, core.ErrTimeout) &&
			(errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)) &&
			parentCtx.Err() == nil {
			return nil, fmt.Errorf("%w: %w", core.ErrTimeout, err)
		}
		return nil, err
	}

	resp.Body = wrapBodyCancel(resp.Body, totalCancel)
	transferred = true
	return resp, nil
}

func (t *transport) doAttempt(req *http.Request) (*http.Response, error) {
	entered := false
	runBreaker := func(ctx context.Context) (*http.Response, error) {
		entered = true
		attemptReq := req.WithContext(ctx)
		if t.cfg.breaker == nil {
			return t.roundTripWithTimeout(attemptReq)
		}

		breakerEntered := false
		var resp *http.Response
		var rtErr error
		_, bErr := breaker.Do(ctx, t.cfg.breaker, func(bCtx context.Context) (struct{}, error) {
			breakerEntered = true
			resp, rtErr = t.roundTripWithTimeout(attemptReq.WithContext(bCtx))
			if rtErr != nil {
				return struct{}{}, rtErr
			}
			switch t.cfg.classifier(resp.StatusCode) {
			case OutcomeAccept, OutcomeRetryableAccept:
				return struct{}{}, nil
			default:
				return struct{}{}, fmt.Errorf("resilience: upstream status %d", resp.StatusCode)
			}
		})
		if !breakerEntered {
			closeBody(attemptReq.Body)
			return nil, bErr
		}
		if rtErr != nil {
			return nil, rtErr
		}
		return resp, nil
	}

	if t.cfg.bulkhead != nil {
		resp, err := bulkhead.Do(req.Context(), t.cfg.bulkhead, runBreaker)
		if err != nil && !entered {
			closeBody(req.Body)
		}
		return resp, err
	}
	return runBreaker(req.Context())
}

func (t *transport) roundTripWithTimeout(req *http.Request) (*http.Response, error) {
	parentCtx := req.Context()
	attemptCtx := parentCtx
	var attemptCancel context.CancelFunc
	if t.cfg.perAttemptTimeout > 0 {
		attemptCtx, attemptCancel = timeout.WithBudget(parentCtx, t.cfg.perAttemptTimeout)
		req = req.WithContext(attemptCtx)
	}
	transferred := false
	defer func() {
		if !transferred && attemptCancel != nil {
			attemptCancel()
		}
	}()

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		if t.cfg.perAttemptTimeout > 0 && errors.Is(context.Cause(attemptCtx), core.ErrTimeout) && parentCtx.Err() == nil {
			if errors.Is(err, core.ErrTimeout) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: %w", core.ErrTimeout, err)
		}
		return nil, err
	}
	resp.Body = wrapBodyCancel(resp.Body, attemptCancel)
	transferred = true
	return resp, nil
}

func (t *transport) isRetryableRequest(req *http.Request) bool {
	if t.cfg.retryNonIdempotent {
		return true
	}
	if req.Header.Get("Idempotency-Key") != "" {
		return true
	}
	switch req.Method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

func bufferRequestBody(body io.ReadCloser, limit int64) ([]byte, bool, error) {
	readLimit := limit
	if limit < math.MaxInt64 {
		readLimit = limit + 1
	}
	buf, err := io.ReadAll(io.LimitReader(body, readLimit))
	if err != nil {
		_ = body.Close()
		return nil, false, err
	}
	if limit < math.MaxInt64 && int64(len(buf)) > limit {
		return buf, false, nil
	}
	_ = body.Close()
	return buf, true, nil
}

func cloneAttemptRequest(ctx context.Context, orig *http.Request, origBody io.ReadCloser, getBody func() (io.ReadCloser, error), attempt int) (*http.Request, error) {
	cloned := orig.Clone(ctx)
	if getBody != nil && (attempt > 1 || (orig.Body != nil && orig.Body != http.NoBody)) {
		body, err := getBody()
		if err != nil {
			return nil, err
		}
		cloned.Body = body
	} else if origBody != nil {
		cloned.Body = origBody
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
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		if secs <= 0 {
			return 0
		}
		const maxSecs = math.MaxInt64 / int64(time.Second)
		if secs > maxSecs {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		d := time.Until(when)
		if d > 0 {
			return d
		}
	}
	return 0
}
