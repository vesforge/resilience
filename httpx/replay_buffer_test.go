package httpx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/retry"
	"github.com/vesforge/resilience/throttle"
)

type closeTrack struct {
	io.Reader
	closed bool
}

func (c *closeTrack) Close() error { c.closed = true; return nil }

func TestNegativePerAttemptTimeoutFailsFast(t *testing.T) {
	called := false
	tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		called = true
		return nil, errors.New("x")
	}), WithPerAttemptTimeout(-1))
	body := &closeTrack{Reader: strings.NewReader("a")}
	req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
	_, err := tr.RoundTrip(req)
	if !errors.Is(err, core.ErrTimeout) || called || !body.closed {
		t.Fatalf("err=%v called=%v closed=%v", err, called, body.closed)
	}
}

func TestOversizedContentLengthStreamsWithoutBuffering(t *testing.T) {
	rp, _ := retry.New(retry.Config{MaxAttempts: 3, BaseDelay: time.Millisecond})
	attempts := 0
	var got string
	var readsBeforeBase int32
	body := newCountingBody("abcdef")
	tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		attempts++
		readsBeforeBase = body.reads.Load()
		b, _ := io.ReadAll(r.Body)
		got = string(b)
		return nil, errors.New("boom")
	}), WithRetry(rp), WithMaxReplayBodyBytes(2))
	req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
	req.ContentLength = 6
	req.GetBody = nil
	_, _ = tr.RoundTrip(req)
	if attempts != 1 || readsBeforeBase != 0 || got != "abcdef" {
		t.Fatalf("attempts=%d readsBeforeBase=%d got=%q", attempts, readsBeforeBase, got)
	}
}

func TestOversizedUnknownLengthBodyReturnsResponseWithoutRetry(t *testing.T) {
	t.Run("503 returns response without budget burn or sleep", func(t *testing.T) {
		budget, _ := retry.NewBudget(retry.BudgetConfig{
			MaxTokens:            1,
			DisableFloorRefill:   true,
			DisableSuccessRefill: true,
		})
		var onRetryCalls atomic.Int32
		rp, _ := retry.New(retry.Config{
			MaxAttempts: 3,
			BaseDelay:   time.Second,
			MaxDelay:    time.Second,
			Jitter:      retry.JitterNone,
			Budget:      budget,
			OnRetry:     func(int, error, time.Duration) { onRetryCalls.Add(1) },
		})
		var attempts atomic.Int32
		var seenBody string
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts.Add(1)
			b, _ := io.ReadAll(r.Body)
			seenBody = string(b)
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("upstream-busy")),
			}, nil
		}), WithRetry(rp), WithMaxReplayBodyBytes(4))

		req, _ := http.NewRequest(http.MethodPut, "http://x/", newCountingBody("0123456789"))
		req.ContentLength = -1
		req.GetBody = nil
		start := time.Now()
		resp, err := tr.RoundTrip(req)
		if err != nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("got resp=%v err=%v, want 503 response", resp, err)
		}
		respBody, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(respBody) != "upstream-busy" || seenBody != "0123456789" {
			t.Fatalf("respBody=%q seenBody=%q", string(respBody), seenBody)
		}
		if attempts.Load() != 1 || onRetryCalls.Load() != 0 || budget.Tokens() != 1 || time.Since(start) >= 500*time.Millisecond {
			t.Fatalf("attempts=%d onRetry=%d tokens=%v elapsed=%v", attempts.Load(), onRetryCalls.Load(), budget.Tokens(), time.Since(start))
		}
	})

	t.Run("429 OutcomeRetryableAccept returns response and records throttle accept", func(t *testing.T) {
		th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 1.1, MinRequests: 1})
		rp, _ := retry.New(retry.Config{MaxAttempts: 3, BaseDelay: time.Second, Jitter: retry.JitterNone})
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			_, _ = io.ReadAll(r.Body)
			return &http.Response{StatusCode: http.StatusTooManyRequests, Header: make(http.Header), Body: http.NoBody}, nil
		}), WithRetry(rp), WithThrottle(th), WithMaxReplayBodyBytes(4), WithStatusClassifier(func(code int) Outcome {
			if code == http.StatusTooManyRequests {
				return OutcomeRetryableAccept
			}
			return DefaultStatusClassifier(code)
		}))
		req, _ := http.NewRequest(http.MethodPut, "http://x/", newCountingBody("0123456789"))
		req.ContentLength = -1
		req.GetBody = nil
		resp, err := tr.RoundTrip(req)
		if err != nil || resp == nil || resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("got resp=%v err=%v", resp, err)
		}
		_ = resp.Body.Close()
		if dp := th.DropProbability(); dp != 0 {
			t.Fatalf("expected OutcomeRetryableAccept recorded as accept (dp=0), got %v", dp)
		}
	})

	t.Run("network error stops immediately without budget burn or sleep", func(t *testing.T) {
		budget, _ := retry.NewBudget(retry.BudgetConfig{
			MaxTokens:            1,
			DisableFloorRefill:   true,
			DisableSuccessRefill: true,
		})
		var onRetryCalls atomic.Int32
		rp, _ := retry.New(retry.Config{
			MaxAttempts: 3,
			BaseDelay:   time.Second,
			MaxDelay:    time.Second,
			Jitter:      retry.JitterNone,
			Budget:      budget,
			OnRetry:     func(int, error, time.Duration) { onRetryCalls.Add(1) },
		})
		netErr := errors.New("connection reset")
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			_, _ = io.ReadAll(r.Body)
			return nil, netErr
		}), WithRetry(rp), WithMaxReplayBodyBytes(4))
		req, _ := http.NewRequest(http.MethodPut, "http://x/", newCountingBody("0123456789"))
		req.ContentLength = -1
		req.GetBody = nil
		start := time.Now()
		_, err := tr.RoundTrip(req)
		if !errors.Is(err, netErr) {
			t.Fatalf("got err=%v, want %v", err, netErr)
		}
		if onRetryCalls.Load() != 0 || budget.Tokens() != 1 || time.Since(start) >= 500*time.Millisecond {
			t.Fatalf("onRetry=%d tokens=%v elapsed=%v", onRetryCalls.Load(), budget.Tokens(), time.Since(start))
		}
	})
}

func TestPerAttemptTimeoutBoundsLazyBodyBuffering(t *testing.T) {
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
	cb, _ := breaker.New(breaker.Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		// Aggressive IsFailure treating all errors (including context.Canceled) as failures.
		IsFailure: func(err error) bool { return err != nil },
	})
	rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})
	th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 1.1, MinRequests: 1})

	tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("base RoundTrip must not run when body buffering times out")
		return nil, nil
	}), WithRetry(rp), WithBulkhead(bh), WithBreaker(cb), WithThrottle(th), WithPerAttemptTimeout(30*time.Millisecond))

	body := &stallBody{unlock: make(chan struct{})}
	req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
	req.ContentLength = -1
	req.GetBody = nil

	start := time.Now()
	_, err := tr.RoundTrip(req)
	if !errors.Is(err, core.ErrTimeout) {
		t.Fatalf("expected core.ErrTimeout, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("body buffering exceeded perAttemptTimeout: %v", time.Since(start))
	}
	if !body.closed.Load() || bh.InFlight() != 0 {
		t.Fatalf("body closed=%v bulkhead inflight=%d", body.closed.Load(), bh.InFlight())
	}
	if cb.State() != breaker.StateClosed || cb.Counts().TotalFailures != 0 {
		t.Fatalf("local body buffering timeout must not trip aggressive breaker: state=%v counts=%+v", cb.State(), cb.Counts())
	}
	if dp := th.DropProbability(); dp != 0 {
		t.Fatalf("local body buffering timeout must be unrecorded from throttle, got %v", dp)
	}
}

func TestCanceledBeforeRetryAttemptClosesBodyAndPanicClosesResponse(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	th, _ := throttle.New(throttle.Config{
		K:           2,
		MinRequests: 1,
		RandFloat64: func() float64 {
			cancel()
			return 0.99
		},
	})
	// Seed one failure so AllowToken takes the RandFloat64 branch.
	_, _ = th.AllowToken()
	th.Record(false)

	rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})
	tr := NewTransport(okBase(), WithThrottle(th), WithRetry(rp))
	body := newCountingBody("payload")
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "http://x/", body)
	if _, err := tr.RoundTrip(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !body.closed.Load() {
		t.Fatal("expected origBody closed when ctx cancels before retry attempt 1")
	}

	// Panic in custom classifier closes received resp.Body.
	respBody := newCountingBody("resp")
	cb, _ := breaker.New(breaker.Config{FailureThreshold: 5})
	trPanic := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: respBody}, nil
	}), WithBreaker(cb), WithStatusClassifier(func(int) Outcome {
		panic("classifier boom")
	}))
	func() {
		defer func() { _ = recover() }()
		req2, _ := http.NewRequest(http.MethodGet, "http://x/", nil)
		_, _ = trPanic.RoundTrip(req2)
	}()
	if !respBody.closed.Load() {
		t.Fatal("expected resp.Body closed when classifier panics")
	}
}
