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
	"sync/atomic"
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
	maxDrainDuration          = 100 * time.Millisecond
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
// memory for retries when req.GetBody is nil. Defaults to 1 MiB. Zero disables
// buffering: such requests are streamed once and never retried. Negative
// values are ignored.
func WithMaxReplayBodyBytes(n int64) Option {
	return func(c *config) {
		if n >= 0 {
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
	statusCode int
	retryAfter time.Duration
	outcome    Outcome
}

func (e *statusError) Error() string {
	return fmt.Sprintf("resilience: unexpected HTTP status %d", e.statusCode)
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
	if t.cfg.totalTimeout < 0 || t.cfg.perAttemptTimeout < 0 {
		closeBody(origBody)
		return nil, core.ErrTimeout
	}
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

	var throttleTok uint64
	throttleSettled := false
	backendAttempted := false
	if t.cfg.throttle != nil {
		var allowed bool
		throttleTok, allowed = t.cfg.throttle.AllowToken()
		if !allowed {
			closeBody(origBody)
			cancelTotal()
			return nil, core.ErrThrottled
		}
		defer func() {
			if !throttleSettled && !backendAttempted {
				t.cfg.throttle.UnrecordToken(throttleTok)
			}
		}()
	}

	canRetry := t.cfg.retry != nil && t.isRetryableRequest(req)
	getBody := req.GetBody
	attemptBody := origBody
	hasBody := origBody != nil && origBody != http.NoBody
	var replay *replayState
	if canRetry && hasBody && getBody == nil {
		if t.cfg.maxReplayBodyBytes <= 0 || req.ContentLength > t.cfg.maxReplayBodyBytes {
			// Replay disabled or declared size exceeds the cap: stream, no retry.
			canRetry = false
		} else {
			// Buffer lazily on attempt 1, after bulkhead and breaker admit it.
			replay = &replayState{origBody: origBody, limit: t.cfg.maxReplayBodyBytes}
			getBody = replay.getBody
		}
	}

	var classifiedResp *http.Response
	var classifiedOutcome Outcome
	classify := func(r *http.Response) Outcome {
		if r != classifiedResp {
			classifiedResp = r
			classifiedOutcome = t.cfg.classifier(r.StatusCode)
		}
		return classifiedOutcome
	}

	var resp *http.Response
	var err error
	var lastStatusOutcome Outcome
	var lastAttemptErr error
	backendFailed := false
	lastErrWasLocal := false
	if canRetry {
		var lastRetryableResp *http.Response
		var finalFailureResp *http.Response
		attemptNum := 0
		retryCtx := retry.WithBeforeSleep(ctx, func(int, time.Duration) {
			if lastRetryableResp != nil {
				drainAndClose(ctx, lastRetryableResp)
				lastRetryableResp = nil
			}
		})

		resp, err = retry.Do(retryCtx, t.cfg.retry, func(rCtx context.Context) (*http.Response, error) {
			attemptNum++
			if attemptNum > 1 && replay != nil && !replay.replayable {
				// Body was streamed (over the cap) or never buffered: cannot replay.
				return nil, core.Permanent(lastAttemptErr)
			}
			lastStatusOutcome = OutcomeAccept
			if lastRetryableResp != nil {
				drainAndClose(rCtx, lastRetryableResp)
				lastRetryableResp = nil
			}
			aReq, cloneErr := cloneAttemptRequest(rCtx, req, attemptBody, getBody, attemptNum)
			if cloneErr != nil {
				lastAttemptErr = cloneErr
				lastErrWasLocal = true
				return nil, core.Permanent(cloneErr)
			}

			reached := false
			var prep func(*http.Request) error
			if attemptNum == 1 && replay != nil {
				prep = replay.prepare
			}
			aResp, aErr := t.doAttempt(aReq, &reached, prep, classify)
			if reached {
				backendAttempted = true
			}
			if aErr != nil {
				lastAttemptErr = aErr
				if replay != nil && replay.bodyErr != nil {
					lastErrWasLocal = true
					return nil, core.Permanent(aErr)
				}
				if !reached || errors.Is(aErr, core.ErrCircuitOpen) || errors.Is(aErr, core.ErrBulkheadFull) {
					lastErrWasLocal = true
					if errors.Is(aErr, core.ErrCircuitOpen) || errors.Is(aErr, core.ErrBulkheadFull) || (replay != nil && !replay.replayable) {
						return nil, core.Permanent(aErr)
					}
					return nil, aErr
				}
				lastErrWasLocal = false
				backendFailed = true
				if replay != nil && !replay.replayable {
					return nil, core.Permanent(aErr)
				}
				return nil, aErr
			}

			lastErrWasLocal = false
			classified := false
			defer func() {
				if !classified {
					closeBody(aResp.Body)
				}
			}()
			outcome := classify(aResp)
			classified = true
			lastStatusOutcome = outcome
			if outcome == OutcomeFailure {
				backendFailed = true
				finalFailureResp = aResp
				se := &statusError{statusCode: aResp.StatusCode, outcome: outcome}
				lastAttemptErr = se
				return nil, core.Permanent(se)
			}
			if outcome == OutcomeRetryableFailure || outcome == OutcomeRetryableAccept {
				if outcome == OutcomeRetryableFailure {
					backendFailed = true
				}
				lastRetryableResp = aResp
				se := &statusError{
					statusCode: aResp.StatusCode,
					retryAfter: parseRetryAfter(aResp.Header.Get("Retry-After")),
					outcome:    outcome,
				}
				lastAttemptErr = se
				if replay != nil && !replay.replayable {
					return nil, core.Permanent(se)
				}
				return nil, se
			}
			lastAttemptErr = nil
			return aResp, nil
		})

		if err != nil {
			if attemptNum == 0 {
				closeBody(origBody)
			}
			var se *statusError
			switch {
			case finalFailureResp != nil:
				resp = finalFailureResp
				err = nil
			case !errors.Is(err, context.DeadlineExceeded) && errors.As(err, &se) && lastRetryableResp != nil &&
				(lastStatusOutcome == OutcomeRetryableFailure || lastStatusOutcome == OutcomeRetryableAccept):
				// Return the final upstream HTTP response to preserve net/http semantics.
				resp = lastRetryableResp
				err = nil
			default:
				if lastRetryableResp != nil {
					if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
						cancelTotal()
						closeBody(lastRetryableResp.Body)
					} else {
						drainAndClose(ctx, lastRetryableResp)
					}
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
				throttleSettled = true
				t.cfg.throttle.UnrecordToken(throttleTok)
			}
			cancelTotal()
			return nil, cloneErr
		}
		resp, err = t.doAttempt(aReq, &backendAttempted, nil, classify)
		lastAttemptErr = err
		if err != nil && backendAttempted && !errors.Is(err, core.ErrCircuitOpen) && !errors.Is(err, core.ErrBulkheadFull) {
			backendFailed = true
		}
	}

	if t.cfg.throttle != nil {
		throttleSettled = true
		switch {
		case errors.Is(err, context.Canceled),
			err != nil && !backendFailed && (!backendAttempted || lastErrWasLocal || lastStatusOutcome == OutcomeRetryableAccept):
			t.cfg.throttle.UnrecordToken(throttleTok)
		case err == nil && resp != nil:
			outcome := classify(resp)
			t.cfg.throttle.Record(outcome == OutcomeAccept || outcome == OutcomeRetryableAccept)
		default:
			t.cfg.throttle.Record(false)
		}
	}

	if err != nil {
		cancelTotal()
		budgetExhausted := errors.Is(ctx.Err(), context.DeadlineExceeded) ||
			errors.Is(err, retry.ErrDelayExceedsDeadline) ||
			(errors.Is(err, context.DeadlineExceeded) && errors.Is(lastAttemptErr, core.ErrTimeout))
		if t.cfg.totalTimeout > 0 && (totalTightened || errors.Is(context.Cause(ctx), core.ErrTimeout)) &&
			!errors.Is(err, core.ErrTimeout) &&
			budgetExhausted &&
			parentCtx.Err() == nil {
			return nil, fmt.Errorf("%w: %w", core.ErrTimeout, err)
		}
		return nil, err
	}

	resp.Body = wrapBodyCancel(resp.Body, totalCancel)
	transferred = true
	return resp, nil
}

func (t *transport) doAttempt(req *http.Request, backendAttempted *bool, prep func(*http.Request) error, classify func(*http.Response) Outcome) (*http.Response, error) {
	entered := false
	runBreaker := func(ctx context.Context) (*http.Response, error) {
		entered = true
		attemptReq := req.WithContext(ctx)
		if t.cfg.breaker == nil {
			return t.roundTripWithTimeout(attemptReq, backendAttempted, prep)
		}

		breakerEntered := false
		var resp *http.Response
		var rtErr error
		completed := false
		defer func() {
			if !completed && resp != nil {
				closeBody(resp.Body)
			}
		}()
		_, bErr := breaker.Do(ctx, t.cfg.breaker, func(bCtx context.Context) (struct{}, error) {
			breakerEntered = true
			bReq := attemptReq.WithContext(bCtx)
			localAttempted := false
			resp, rtErr = t.roundTripWithTimeout(bReq, &localAttempted, prep)
			if localAttempted && backendAttempted != nil {
				*backendAttempted = true
			}
			if rtErr != nil {
				if !localAttempted {
					// Local body-read failure is neutral for breaker accounting.
					return struct{}{}, breaker.Ignore(rtErr)
				}
				return struct{}{}, rtErr
			}
			switch classify(resp) {
			case OutcomeAccept, OutcomeRetryableAccept:
				return struct{}{}, nil
			default:
				return struct{}{}, breaker.ForceFailure(fmt.Errorf("resilience: upstream status %d", resp.StatusCode))
			}
		})
		completed = true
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

func (t *transport) roundTripWithTimeout(req *http.Request, backendAttempted *bool, prep func(*http.Request) error) (*http.Response, error) {
	if t.cfg.perAttemptTimeout < 0 {
		closeBody(req.Body)
		return nil, core.ErrTimeout
	}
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

	if prep != nil {
		if perr := prep(req); perr != nil {
			if t.cfg.perAttemptTimeout > 0 && errors.Is(context.Cause(attemptCtx), core.ErrTimeout) && parentCtx.Err() == nil {
				if errors.Is(perr, core.ErrTimeout) {
					return nil, perr
				}
				return nil, fmt.Errorf("%w: %w", core.ErrTimeout, perr)
			}
			return nil, perr
		}
	}
	if backendAttempted != nil {
		*backendAttempted = true
	}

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

// When ctx can be canceled or expire, body.Close is invoked concurrently with a
// stalled Read to unblock it; per http.Request.Body's contract, Close must be
// safe to call concurrently with Read. Reads proceed in bounded chunks and ctx
// is checked between chunks, so the reader goroutine exits promptly.
func bufferRequestBody(ctx context.Context, body io.ReadCloser, limit int64) ([]byte, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			_ = body.Close()
			return nil, false, err
		}
	}
	readLimit := limit
	if limit < math.MaxInt64 {
		readLimit = limit + 1
	}

	if ctx == nil || ctx.Done() == nil {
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

	var closeOnce sync.Once
	closeBodyOnce := func() {
		closeOnce.Do(func() { _ = body.Close() })
	}

	type readResult struct {
		buf      []byte
		err      error
		panicked bool
		panicVal any
	}
	ch := make(chan readResult, 1)
	go func() {
		finished := false
		defer func() {
			if p := recover(); p != nil {
				ch <- readResult{panicked: true, panicVal: p}
			} else if !finished {
				// runtime.Goexit inside Read: unblock the waiting caller.
				ch <- readResult{err: io.ErrUnexpectedEOF}
			}
		}()
		var out []byte
		chunk := make([]byte, 32*1024)
		remaining := readLimit
		var rerr error
		for remaining > 0 {
			if cerr := ctx.Err(); cerr != nil {
				rerr = cerr
				break
			}
			buf := chunk
			if int64(len(buf)) > remaining {
				buf = buf[:remaining]
			}
			n, err := body.Read(buf)
			out = append(out, buf[:n]...)
			remaining -= int64(n)
			if err != nil {
				if err != io.EOF {
					rerr = err
				}
				break
			}
		}
		finished = true
		ch <- readResult{buf: out, err: rerr}
	}()

	select {
	case res := <-ch:
		if res.panicked {
			closeBodyOnce()
			panic(res.panicVal)
		}
		if res.err != nil {
			closeBodyOnce()
			return nil, false, res.err
		}
		if limit < math.MaxInt64 && int64(len(res.buf)) > limit {
			return res.buf, false, nil
		}
		closeBodyOnce()
		return res.buf, true, nil
	case <-ctx.Done():
		// Closing body unblocks stalled reads on pipes/sockets when ctx expires.
		closeBodyOnce()
		return nil, false, ctx.Err()
	}
}

func cloneAttemptRequest(ctx context.Context, orig *http.Request, origBody io.ReadCloser, getBody func() (io.ReadCloser, error), attempt int) (*http.Request, error) {
	cloned := orig.Clone(ctx)
	if getBody != nil && attempt > 1 {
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

// drainAndClose reads up to maxDrainResponseBytes within maxDrainDuration and
// ctx so HTTP/1.1 keep-alive connections can be reused. When the drain bound
// expires or ctx cancels, body.Close is called concurrently to unblock Read.
func drainAndClose(ctx context.Context, resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	body := resp.Body
	// Empty bodies, HTTP/2 streams, and large bodies do not need draining.
	if body == http.NoBody || (resp.ProtoMajor >= 1 && resp.ContentLength == 0) || resp.ProtoMajor >= 2 || resp.ContentLength > maxDrainResponseBytes {
		_ = body.Close()
		return
	}
	if ctx != nil && ctx.Err() != nil {
		_ = body.Close()
		return
	}
	var closeOnce sync.Once
	closeBodyOnce := func() {
		closeOnce.Do(func() { _ = body.Close() })
	}
	var aborted atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		var buf [4096]byte
		remaining := int64(maxDrainResponseBytes)
		for remaining > 0 && !aborted.Load() {
			if ctx != nil && ctx.Err() != nil {
				return
			}
			chunk := buf[:]
			if int64(len(chunk)) > remaining {
				chunk = chunk[:remaining]
			}
			n, err := body.Read(chunk)
			remaining -= int64(n)
			if err != nil {
				return
			}
		}
	}()
	timer := time.NewTimer(maxDrainDuration)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case <-done:
		closeBodyOnce()
	case <-timer.C:
		aborted.Store(true)
		closeBodyOnce()
	case <-ctxDone:
		aborted.Store(true)
		closeBodyOnce()
	}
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

// replayState lazily buffers a request body that has no GetBody so that it can
// be replayed on retries. Buffering happens on attempt 1 only, after the
// bulkhead and circuit breaker have admitted the attempt, which bounds the
// number of concurrently buffered bodies.
type replayState struct {
	origBody   io.ReadCloser
	limit      int64
	buffered   []byte
	replayable bool
	bodyErr    error
}

// prepare buffers r.Body (the original body) and swaps in a replayable or
// streaming body. On error the original body is closed.
func (s *replayState) prepare(r *http.Request) error {
	buf, fits, err := bufferRequestBody(r.Context(), s.origBody, s.limit)
	if err != nil {
		s.bodyErr = err
		return err
	}
	s.buffered = buf
	s.replayable = fits
	if fits {
		r.Body = io.NopCloser(bytes.NewReader(buf))
		r.GetBody = s.getBody
		return nil
	}
	r.Body = multiReadCloser{
		Reader: io.MultiReader(bytes.NewReader(buf), s.origBody),
		Closer: s.origBody,
	}
	return nil
}

func (s *replayState) getBody() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(s.buffered)), nil
}
