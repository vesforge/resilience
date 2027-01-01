package httpx

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/retry"
	"github.com/vesforge/resilience/throttle"
)

func TestTransportRetryOn503AndBodyReplay(t *testing.T) {
	var attempts atomic.Int32
	var receivedBodies []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		receivedBodies = append(receivedBodies, string(b))
		mu.Unlock()
		if attempts.Add(1) < 3 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("busy"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	rp, err := retry.New(retry.Config{
		MaxAttempts: 3,
		BaseDelay:   time.Millisecond,
		MaxDelay:    5 * time.Millisecond,
		Jitter:      retry.JitterNone,
	})
	if err != nil {
		t.Fatalf("retry.New: %v", err)
	}

	client := NewClient(WithRetry(rp))

	// POST without Idempotency-Key must NOT retry.
	reqNoKey, _ := http.NewRequest(http.MethodPost, srv.URL, bytes.NewBufferString(`{"a":1}`))
	resp, err := client.Do(reqNoKey)
	if err != nil {
		t.Fatalf("POST without key: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || attempts.Load() != 1 {
		t.Fatalf("expected single attempt 503 for non-idempotent POST, got status=%d attempts=%d", resp.StatusCode, attempts.Load())
	}

	// POST with Idempotency-Key MUST retry and replay exact body.
	attempts.Store(0)
	mu.Lock()
	receivedBodies = nil
	mu.Unlock()

	reqWithKey, _ := http.NewRequest(http.MethodPost, srv.URL, io.NopCloser(bytes.NewBufferString(`{"b":2}`)))
	reqWithKey.Header.Set("Idempotency-Key", "idem-123")
	resp, err = client.Do(reqWithKey)
	if err != nil {
		t.Fatalf("POST with key: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok" || attempts.Load() != 3 {
		t.Fatalf("got status=%d body=%q attempts=%d", resp.StatusCode, string(body), attempts.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	for i, got := range receivedBodies {
		if got != `{"b":2}` {
			t.Fatalf("attempt %d body=%q, want {\"b\":2}", i, got)
		}
	}
}

func TestTransportBreakerTripsOn500Not404(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusNotFound)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(code.Load()))
	}))
	defer srv.Close()

	cb, err := breaker.New(breaker.Config{FailureThreshold: 2, OpenTimeout: time.Minute})
	if err != nil {
		t.Fatalf("breaker.New: %v", err)
	}
	client := NewClient(WithBreaker(cb))

	// 404 responses should NOT trip the breaker.
	for i := 0; i < 4; i++ {
		resp, err := client.Get(srv.URL)
		if err != nil {
			t.Fatalf("404 request %d failed: %v", i, err)
		}
		_ = resp.Body.Close()
	}
	if cb.State() != breaker.StateClosed {
		t.Fatalf("expected closed after 404s, got %v", cb.State())
	}

	// 500 responses trip the breaker after 2 failures.
	code.Store(http.StatusInternalServerError)
	for i := 0; i < 2; i++ {
		resp, err := client.Get(srv.URL)
		if err != nil {
			t.Fatalf("500 request %d err: %v", i, err)
		}
		_ = resp.Body.Close()
	}
	if cb.State() != breaker.StateOpen {
		t.Fatalf("expected open after 500s, got %v", cb.State())
	}

	if _, err := client.Get(srv.URL); !errors.Is(err, core.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
}

func TestTransportBulkheadThrottleAndTimeouts(t *testing.T) {
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			<-gate
		}
		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	var wg sync.WaitGroup
	defer func() {
		close(gate)
		wg.Wait()
		srv.Close()
	}()

	// Bulkhead rejects second concurrent call.
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
	bhClient := NewClient(WithBulkhead(bh))
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := bhClient.Get(srv.URL + "/slow")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	deadline := time.Now().Add(200 * time.Millisecond)
	for bh.InFlight() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if _, err := bhClient.Get(srv.URL + "/ok"); !errors.Is(err, core.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}

	// Per-attempt timeout returns ErrTimeout.
	toClient := NewClient(WithPerAttemptTimeout(20 * time.Millisecond))
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/slow", nil)
	if _, err := toClient.Do(req); !errors.Is(err, core.ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}

	// Total timeout stops retry loops cleanly.
	rp, _ := retry.New(retry.Config{MaxAttempts: 5, BaseDelay: 50 * time.Millisecond, Jitter: retry.JitterNone})
	totClient := NewClient(WithRetry(rp), WithTotalTimeout(25*time.Millisecond))
	if _, err := totClient.Get(srv.URL + "/fail"); !errors.Is(err, core.ErrTimeout) {
		t.Fatalf("expected total ErrTimeout, got %v", err)
	}

	// Adaptive throttle drops after repeated failures.
	th, _ := throttle.New(throttle.Config{
		K:           2.0,
		MinRequests: 4,
		RandFloat64: func() float64 { return 0.01 },
	})
	thClient := NewClient(WithThrottle(th))
	for i := 0; i < 5; i++ {
		resp, err := thClient.Get(srv.URL + "/fail")
		if err == nil {
			_ = resp.Body.Close()
		}
	}
	if _, err := thClient.Get(srv.URL + "/fail"); !errors.Is(err, core.ErrThrottled) {
		t.Fatalf("expected ErrThrottled under overload, got %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type trackingBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *trackingBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestTransportBodyLifecycleAndStreamingTimeouts(t *testing.T) {
	var seenCtx context.Context
	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		seenCtx = req.Context()
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewReader([]byte("stream-payload"))),
		}, nil
	})

	tr := NewTransport(base, WithTotalTimeout(time.Second), WithPerAttemptTimeout(time.Second))
	req, _ := http.NewRequest(http.MethodGet, "https://example.com/stream", nil)
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	if seenCtx.Err() != nil {
		t.Fatalf("request context must stay alive until resp.Body.Close(), got %v", seenCtx.Err())
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil || string(data) != "stream-payload" {
		t.Fatalf("ReadAll got (%q, %v)", string(data), err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if seenCtx.Err() == nil {
		t.Fatal("expected request context to be canceled after resp.Body.Close()")
	}

	// Early rejection (ErrCircuitOpen) must close caller's req.Body.
	cb, _ := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: time.Minute})
	_ = cb.Execute(context.Background(), func(context.Context) error { return errors.New("trip") })
	trOpen := NewTransport(base, WithBreaker(cb))
	body := &trackingBody{Reader: bytes.NewBufferString("hello")}
	reqOpen, _ := http.NewRequest(http.MethodPost, "https://example.com/open", body)
	if _, err := trOpen.RoundTrip(reqOpen); !errors.Is(err, core.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if !body.closed.Load() {
		t.Fatal("expected caller req.Body to be closed on ErrCircuitOpen")
	}

	// bufferRequestBody handles math.MaxInt64 without overflow.
	buf, fits, err := bufferRequestBody(context.Background(), io.NopCloser(bytes.NewBufferString("abc")), math.MaxInt64)
	if err != nil || !fits || string(buf) != "abc" {
		t.Fatalf("bufferRequestBody(MaxInt64) got (%q, %v, %v)", string(buf), fits, err)
	}

	// Oversized replay body must not mutate caller's req.Body field.
	origBody := &trackingBody{Reader: bytes.NewBufferString("0123456789")}
	reqLarge, _ := http.NewRequest(http.MethodPut, "https://example.com/large", origBody)
	var received string
	rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: retry.JitterNone})
	trLarge := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		received = string(b)
		_ = r.Body.Close()
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}), WithRetry(rp), WithMaxReplayBodyBytes(4))
	respLarge, err := trLarge.RoundTrip(reqLarge)
	if err != nil {
		t.Fatalf("trLarge.RoundTrip: %v", err)
	}
	_ = respLarge.Body.Close()
	if received != "0123456789" {
		t.Fatalf("got body %q, want 0123456789", received)
	}
	if reqLarge.Body != origBody {
		t.Fatal("RoundTrip must not mutate caller's req.Body field")
	}
}

func TestTransportPerAttemptTimeoutRetryBulkheadAndEmptyMethod(t *testing.T) {
	// PerAttemptTimeout retries cleanly under default RetryIf.
	var attempts atomic.Int32
	rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: retry.JitterNone})
	tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if attempts.Add(1) == 1 {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}), WithRetry(rp), WithPerAttemptTimeout(20*time.Millisecond))

	// Empty Method is treated as GET (retryable).
	req := &http.Request{Method: "", Header: make(http.Header)}
	resp, err := tr.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK || attempts.Load() != 2 {
		t.Fatalf("expected retry on empty method + PerAttemptTimeout: resp=%v err=%v attempts=%d", resp, err, attempts.Load())
	}
	_ = resp.Body.Close()

	// ErrBulkheadFull must NOT trip the circuit breaker (even with aggressive IsFailure).
	cb, _ := breaker.New(breaker.Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		IsFailure:        func(err error) bool { return err != nil },
	})
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
	release, _ := bh.Acquire(context.Background())
	defer release()

	trBH := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}), WithBreaker(cb), WithBulkhead(bh))
	reqBH, _ := http.NewRequest(http.MethodGet, "https://example.com/bh", nil)
	if _, err := trBH.RoundTrip(reqBH); !errors.Is(err, core.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}
	if cb.State() != breaker.StateClosed || cb.Counts().Requests != 0 {
		t.Fatalf("ErrBulkheadFull must not trip or touch breaker, got state=%v counts=%+v", cb.State(), cb.Counts())
	}

	// OutcomeRetryableAccept retries without tripping breaker.
	var calls429 atomic.Int32
	cb429, _ := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: time.Minute})
	tr429 := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		if calls429.Add(1) == 1 {
			return &http.Response{StatusCode: http.StatusTooManyRequests, Header: make(http.Header), Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}, nil
	}), WithRetry(rp), WithBreaker(cb429), WithStatusClassifier(func(code int) Outcome {
		if code == http.StatusTooManyRequests {
			return OutcomeRetryableAccept
		}
		return DefaultStatusClassifier(code)
	}))
	req429, _ := http.NewRequest(http.MethodGet, "https://example.com/429", nil)
	resp429, err := tr429.RoundTrip(req429)
	if err != nil || resp429.StatusCode != http.StatusOK || calls429.Load() != 2 {
		t.Fatalf("OutcomeRetryableAccept got resp=%v err=%v calls=%d", resp429, err, calls429.Load())
	}
	_ = resp429.Body.Close()
	if cb429.State() != breaker.StateClosed || cb429.Counts().TotalFailures != 0 {
		t.Fatalf("OutcomeRetryableAccept must not record breaker failure, got state=%v counts=%+v", cb429.State(), cb429.Counts())
	}
}

func TestParseRetryAfterOverflow(t *testing.T) {
	if got := parseRetryAfter("9999999999999"); got != time.Duration(math.MaxInt64) {
		t.Fatalf("duration overflow got %v, want MaxInt64", got)
	}
	if got := parseRetryAfter("99999999999999999999999999999"); got != time.Duration(math.MaxInt64) {
		t.Fatalf("int64 overflow got %v, want MaxInt64", got)
	}
	if got := parseRetryAfter("-99999999999999999999999999999"); got != 0 {
		t.Fatalf("negative overflow got %v, want 0", got)
	}
	if got := parseRetryAfter("3"); got != 3*time.Second {
		t.Fatalf("got %v, want 3s", got)
	}
	futureDate := time.Now().UTC().Add(30 * time.Second).Format(http.TimeFormat)
	if got := parseRetryAfter(futureDate); got <= 0 || got > 31*time.Second {
		t.Fatalf("HTTP-date Retry-After got %v, want (0, 31s]", got)
	}
	pastDate := time.Now().UTC().Add(-30 * time.Second).Format(http.TimeFormat)
	if got := parseRetryAfter(pastDate); got != 0 {
		t.Fatalf("past HTTP-date Retry-After got %v, want 0", got)
	}
}

type countCloseBody struct {
	io.Reader
	closes atomic.Int32
}

func (b *countCloseBody) Close() error {
	b.closes.Add(1)
	return nil
}

func TestTransportRound2Regressions(t *testing.T) {
	// Custom allowlist IsFailure + panic records failure and does not wedge HalfOpen.
	errUpstream := errors.New("upstream")
	cb, err := breaker.New(breaker.Config{
		FailureThreshold:  1,
		OpenTimeout:       10 * time.Millisecond,
		HalfOpenMaxProbes: 1,
		IsFailure:         func(err error) bool { return errors.Is(err, errUpstream) },
	})
	if err != nil {
		t.Fatalf("breaker.New: %v", err)
	}
	_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
	time.Sleep(15 * time.Millisecond)

	trPanic := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		panic("transport panic")
	}), WithBreaker(cb))
	var recovered bool
	func() {
		defer func() {
			if recover() != nil {
				recovered = true
			}
		}()
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/panic", nil)
		_, _ = trPanic.RoundTrip(req)
	}()
	if !recovered {
		t.Fatal("expected panic to propagate")
	}
	if cb.State() != breaker.StateOpen {
		t.Fatalf("expected HalfOpen panic to reopen breaker even with allowlist IsFailure, got %v", cb.State())
	}

	// Bulkhead + canceled base.RoundTrip closes req.Body exactly once.
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 2})
	trCancel := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		_ = r.Body.Close()
		return nil, context.Canceled
	}), WithBulkhead(bh))
	body := &countCloseBody{Reader: bytes.NewBufferString("payload")}
	reqCancel, _ := http.NewRequest(http.MethodPost, "https://example.com/cancel", body)
	if _, err := trCancel.RoundTrip(reqCancel); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if got := body.closes.Load(); got != 1 {
		t.Fatalf("expected req.Body closed exactly once, got %d", got)
	}

	// Caller's shorter deadline must NOT be wrapped as core.ErrTimeout.
	trShortParent := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}), WithTotalTimeout(5*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	reqShort, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/short", nil)
	_, err = trShortParent.RoundTrip(reqShort)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if errors.Is(err, core.ErrTimeout) {
		t.Fatalf("caller deadline must not be wrapped as core.ErrTimeout, got %v", err)
	}

	// Zero timeouts must NOT wrap resp.Body.
	rawBody := &trackingBody{Reader: bytes.NewBufferString("raw")}
	trNoTimeout := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: rawBody}, nil
	}))
	reqRaw, _ := http.NewRequest(http.MethodGet, "https://example.com/raw", nil)
	respRaw, err := trNoTimeout.RoundTrip(reqRaw)
	if err != nil {
		t.Fatalf("trNoTimeout.RoundTrip: %v", err)
	}
	if respRaw.Body != rawBody {
		t.Fatalf("expected resp.Body to remain unwrapped when timeouts are zero, got %T", respRaw.Body)
	}
	_ = respRaw.Body.Close()

	// cancelOnCloseReadCloser still invokes cancel if underlying Close panics.
	cancelCalled := false
	wrapped := wrapBodyCancel(panicCloseBody{}, func() { cancelCalled = true })
	func() {
		defer func() { _ = recover() }()
		_ = wrapped.Close()
	}()
	if !cancelCalled {
		t.Fatal("expected cancel to run even when ReadCloser.Close panics")
	}
}

func TestTransportPhase3Regressions(t *testing.T) {
	t.Run("custom allowlist IsFailure still trips on HTTP 500", func(t *testing.T) {
		errAllowed := errors.New("allowlisted")
		cb, err := breaker.New(breaker.Config{
			FailureThreshold: 1,
			OpenTimeout:      time.Minute,
			IsFailure:        func(err error) bool { return errors.Is(err, errAllowed) },
		})
		if err != nil {
			t.Fatalf("breaker.New: %v", err)
		}
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusInternalServerError, Header: make(http.Header), Body: http.NoBody}, nil
		}), WithBreaker(cb))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/500", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		_ = resp.Body.Close()
		if cb.State() != breaker.StateOpen {
			t.Fatalf("expected HTTP 500 to trip allowlist breaker open, got %v", cb.State())
		}
	})

	t.Run("retryable response body closed before backoff sleep", func(t *testing.T) {
		var bodyClosedBeforeSleep atomic.Bool
		var body *countCloseBody
		rp, err := retry.New(retry.Config{
			MaxAttempts: 2,
			BaseDelay:   30 * time.Millisecond,
			Jitter:      retry.JitterNone,
			OnRetry: func(int, error, time.Duration) {
				if body != nil && body.closes.Load() > 0 {
					bodyClosedBeforeSleep.Store(true)
				}
			},
		})
		if err != nil {
			t.Fatalf("retry.New: %v", err)
		}
		var calls atomic.Int32
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				body = &countCloseBody{Reader: bytes.NewBufferString("busy")}
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header), Body: body}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}, nil
		}), WithRetry(rp))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/retry-close", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		_ = resp.Body.Close()
		if !bodyClosedBeforeSleep.Load() {
			t.Fatal("expected lastRetryableResp.Body to be closed before retry sleep")
		}
	})

	t.Run("local ErrCircuitOpen does not penalize adaptive throttle", func(t *testing.T) {
		cb, _ := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: time.Minute})
		_ = cb.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
		th, _ := throttle.New(throttle.Config{K: 2, MinRequests: 1})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("should not call backend when breaker is open")
			return nil, nil
		}), WithBreaker(cb), WithThrottle(th))
		for range 5 {
			req, _ := http.NewRequest(http.MethodGet, "https://example.com/open", nil)
			if _, err := tr.RoundTrip(req); !errors.Is(err, core.ErrCircuitOpen) {
				t.Fatalf("expected ErrCircuitOpen, got %v", err)
			}
		}
		if p := th.DropProbability(); p != 0 {
			t.Fatalf("expected local ErrCircuitOpen not to raise drop probability, got %v", p)
		}
	})

	t.Run("downstream context.DeadlineExceeded before TotalTimeout not wrapped as ErrTimeout", func(t *testing.T) {
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, context.DeadlineExceeded
		}), WithTotalTimeout(5*time.Second))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/ds-deadline", nil)
		_, err := tr.RoundTrip(req)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected raw context.DeadlineExceeded without core.ErrTimeout wrap, got %v", err)
		}
	})

	t.Run("OutcomeFailure does not credit retry budget", func(t *testing.T) {
		budget, _ := retry.NewBudget(retry.BudgetConfig{
			MaxTokens:          10,
			RefillPerSuccess:   5,
			DisableFloorRefill: true,
		})
		if !budget.TryConsume() {
			t.Fatal("expected TryConsume to succeed")
		}
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Budget: budget})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNotImplemented, Header: make(http.Header), Body: http.NoBody}, nil
		}), WithRetry(rp), WithStatusClassifier(func(code int) Outcome {
			if code == http.StatusNotImplemented {
				return OutcomeFailure
			}
			return OutcomeAccept
		}))
		before := budget.Tokens()
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/501", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("expected 501, got %d", resp.StatusCode)
		}
		if after := budget.Tokens(); after > before {
			t.Fatalf("OutcomeFailure must not credit retry budget: before=%v after=%v", before, after)
		}
	})

	t.Run("TotalTimeout wraps ErrTimeout when retry delay exceeds remaining budget", func(t *testing.T) {
		rp, _ := retry.New(retry.Config{MaxAttempts: 3, BaseDelay: 500 * time.Millisecond, Jitter: retry.JitterNone})
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}), WithTotalTimeout(200*time.Millisecond), WithPerAttemptTimeout(40*time.Millisecond), WithRetry(rp))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/budget", nil)
		_, err := tr.RoundTrip(req)
		if !errors.Is(err, core.ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected core.ErrTimeout wrapping context.DeadlineExceeded, got %v", err)
		}
	})

	t.Run("stale OutcomeRetryableAccept does not hide subsequent timeout from throttle", func(t *testing.T) {
		th, err := throttle.New(throttle.Config{
			Window:      time.Minute,
			Buckets:     6,
			K:           1.1,
			MinRequests: 1,
		})
		if err != nil {
			t.Fatalf("throttle.New: %v", err)
		}
		var attempt atomic.Int32
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: retry.JitterNone})
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if attempt.Add(1) == 1 {
				return &http.Response{StatusCode: http.StatusTooManyRequests, Header: make(http.Header), Body: http.NoBody}, nil
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		}),
			WithThrottle(th),
			WithRetry(rp),
			WithPerAttemptTimeout(25*time.Millisecond),
			WithStatusClassifier(func(code int) Outcome {
				if code == http.StatusTooManyRequests {
					return OutcomeRetryableAccept
				}
				return OutcomeAccept
			}),
		)
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/429-then-timeout", nil)
		if _, err := tr.RoundTrip(req); !errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected ErrTimeout on second attempt, got %v", err)
		}
		if dp := th.DropProbability(); dp == 0 {
			t.Fatalf("expected timeout after 429 to be recorded as throttle failure (DropProbability > 0), got %v", dp)
		}
	})

	t.Run("custom RetryIf cannot retry OutcomeFailure or leak body", func(t *testing.T) {
		var calls atomic.Int32
		rp, _ := retry.New(retry.Config{
			MaxAttempts: 3,
			BaseDelay:   time.Millisecond,
			RetryIf:     func(err error) bool { return err != nil },
		})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return &http.Response{StatusCode: http.StatusNotImplemented, Header: make(http.Header), Body: http.NoBody}, nil
		}), WithRetry(rp), WithStatusClassifier(func(int) Outcome { return OutcomeFailure }))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/perm", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		_ = resp.Body.Close()
		if calls.Load() != 1 {
			t.Fatalf("expected OutcomeFailure not to retry under custom RetryIf, got %d calls", calls.Load())
		}
	})

	t.Run("bufferRequestBody propagates Read panic cleanly", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic from Read to propagate to caller")
			}
		}()
		_, _, _ = bufferRequestBody(ctx, panicReadBody{}, 1024)
	})

	t.Run("clone error before backend call unrecords throttle token", func(t *testing.T) {
		th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 1.1, MinRequests: 1})
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			// Attempt 1 uses the original body; GetBody is only used for replays.
			return &http.Response{StatusCode: http.StatusTooManyRequests, Body: http.NoBody}, nil
		}), WithThrottle(th), WithRetry(rp), WithStatusClassifier(func(int) Outcome { return OutcomeRetryableAccept }))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/clone-fail", bytes.NewBufferString("x"))
		req.GetBody = func() (io.ReadCloser, error) { return nil, errors.New("clone failed") }
		if _, err := tr.RoundTrip(req); err == nil {
			t.Fatal("expected clone error")
		}
		if dp := th.DropProbability(); dp != 0 {
			t.Fatalf("expected local clone error unrecorded from throttle (DropProbability == 0), got %v", dp)
		}
	})

	t.Run("non-comparable DeadlineExceeded error and Permanent(DeadlineExceeded) do not panic or wrap ErrTimeout", func(t *testing.T) {
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, uncomparableDeadlineErr{tag: []string{"x"}}
		}), WithTotalTimeout(2*time.Second), WithRetry(rp))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/uncomp", nil)
		_, err := tr.RoundTrip(req)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected bare DeadlineExceeded (not ErrTimeout), got %v", err)
		}

		trPerm := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, core.Permanent(context.DeadlineExceeded)
		}), WithTotalTimeout(2*time.Second), WithRetry(rp))
		req2, _ := http.NewRequest(http.MethodGet, "https://example.com/perm-dl", nil)
		_, err = trPerm.RoundTrip(req2)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected Permanent(DeadlineExceeded) unwrapped without ErrTimeout, got %v", err)
		}
	})

	t.Run("outer WithBeforeSleep does not leak into nested retry.Do", func(t *testing.T) {
		var outerSleeps atomic.Int32
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: retry.JitterNone})
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var n int
			_, _ = retry.Do(r.Context(), rp, func(context.Context) (int, error) {
				n++
				if n == 1 {
					return 0, errors.New("inner transient")
				}
				return 1, nil
			})
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}), WithRetry(rp))
		ctx := retry.WithBeforeSleep(context.Background(), func(int, time.Duration) {
			outerSleeps.Add(1)
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/no-leak", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		_ = resp.Body.Close()
		if outerSleeps.Load() != 0 {
			t.Fatalf("expected outer WithBeforeSleep not invoked by nested retry.Do, got %d", outerSleeps.Load())
		}
	})

	t.Run("panic in bufferRequestBody unrecords throttle and nil ctx is safe", func(t *testing.T) {
		th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 1.1, MinRequests: 1})
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}), WithThrottle(th), WithRetry(rp))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/panic-buf", panicReadBody{})
		func() {
			defer func() { _ = recover() }()
			_, _ = tr.RoundTrip(req)
		}()
		if dp := th.DropProbability(); dp != 0 {
			t.Fatalf("expected panic during bufferRequestBody unrecorded, got drop prob %v", dp)
		}
		// Direct nil-context bufferRequestBody must not panic.
		//nolint:staticcheck // intentional nil-context defensive check
		buf, ok, err := bufferRequestBody(nil, io.NopCloser(bytes.NewBufferString("hi")), 1024)
		if err != nil || !ok || string(buf) != "hi" {
			t.Fatalf("expected nil-ctx bufferRequestBody ok, got buf=%q ok=%v err=%v", string(buf), ok, err)
		}
	})

	t.Run("OutcomeRetryableAccept followed by local ErrBulkheadFull unrecords throttle", func(t *testing.T) {
		th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 1.1, MinRequests: 1})
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
		var holdRelease func()
		rpSaturate, _ := retry.New(retry.Config{
			MaxAttempts: 2,
			BaseDelay:   time.Millisecond,
			Jitter:      retry.JitterNone,
			OnRetry: func(int, error, time.Duration) {
				if r, ok := bh.TryAcquire(); ok {
					holdRelease = r
				}
			},
		})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusTooManyRequests, Header: make(http.Header), Body: http.NoBody}, nil
		}), WithThrottle(th), WithBulkhead(bh), WithRetry(rpSaturate), WithStatusClassifier(func(code int) Outcome {
			if code == http.StatusTooManyRequests {
				return OutcomeRetryableAccept
			}
			return DefaultStatusClassifier(code)
		}))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/429-bh", nil)
		_, err := tr.RoundTrip(req)
		if holdRelease != nil {
			holdRelease()
		}
		if !errors.Is(err, core.ErrBulkheadFull) {
			t.Fatalf("expected ErrBulkheadFull on attempt 2, got %v", err)
		}
		if dp := th.DropProbability(); dp != 0 {
			t.Fatalf("expected 429 then local ErrBulkheadFull unrecorded, got drop prob %v", dp)
		}
	})

	t.Run("bulkhead wait deadline unrecords throttle and negative timeouts fail closed", func(t *testing.T) {
		th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 1.1, MinRequests: 1})
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1, MaxWait: 5 * time.Second})
		release, ok := bh.TryAcquire()
		if !ok {
			t.Fatal("expected bulkhead slot")
		}
		defer release()

		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("backend must not be called while waiting on bulkhead")
			return nil, nil
		}), WithThrottle(th), WithBulkhead(bh), WithTotalTimeout(20*time.Millisecond))
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/bh-timeout", nil)
		if _, err := tr.RoundTrip(req); !errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected ErrTimeout on bulkhead wait deadline, got %v", err)
		}
		if dp := th.DropProbability(); dp != 0 {
			t.Fatalf("expected bulkhead wait timeout unrecorded from throttle, got %v", dp)
		}

		// Negative TotalTimeout and PerAttemptTimeout fail closed immediately.
		trNegTotal := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("backend must not be called for negative TotalTimeout")
			return nil, nil
		}), WithTotalTimeout(-time.Second))
		reqNT, _ := http.NewRequest(http.MethodGet, "https://example.com/neg-total", nil)
		if _, err := trNegTotal.RoundTrip(reqNT); !errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected ErrTimeout for negative TotalTimeout, got %v", err)
		}
		trNegAttempt := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("backend must not be called for negative PerAttemptTimeout")
			return nil, nil
		}), WithPerAttemptTimeout(-time.Second))
		reqNA, _ := http.NewRequest(http.MethodGet, "https://example.com/neg-attempt", nil)
		if _, err := trNegAttempt.RoundTrip(reqNA); !errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected ErrTimeout for negative PerAttemptTimeout, got %v", err)
		}
	})

	t.Run("ErrDelayExceedsDeadline skips blocking drainAndClose", func(t *testing.T) {
		var bodyClosed atomic.Bool
		blockRelease := make(chan struct{})
		defer close(blockRelease)
		rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})
		tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Retry-After", "30")
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     hdr,
				Body:       &blockingReadCloseBody{release: blockRelease, closed: &bodyClosed},
			}, nil
		}), WithRetry(rp), WithTotalTimeout(5*time.Second))

		start := time.Now()
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/fail-fast", nil)
		if _, err := tr.RoundTrip(req); !errors.Is(err, core.ErrTimeout) {
			t.Fatalf("expected ErrTimeout, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("expected fail-fast without draining stalled body, took %v", elapsed)
		}
		if !bodyClosed.Load() {
			t.Fatal("expected response body closed")
		}
	})
}

type blockingReadCloseBody struct {
	release chan struct{}
	closed  *atomic.Bool
}

func (b *blockingReadCloseBody) Read([]byte) (int, error) {
	<-b.release
	return 0, io.EOF
}

func (b *blockingReadCloseBody) Close() error {
	b.closed.Store(true)
	return nil
}

type uncomparableDeadlineErr struct{ tag []string }

func (uncomparableDeadlineErr) Error() string { return "uncomparable deadline" }
func (uncomparableDeadlineErr) Unwrap() error { return context.DeadlineExceeded }

type panicReadBody struct{}

func (panicReadBody) Read([]byte) (int, error) { panic("read boom") }
func (panicReadBody) Close() error             { return nil }

type panicCloseBody struct{}

func (panicCloseBody) Read([]byte) (int, error) { return 0, io.EOF }
func (panicCloseBody) Close() error             { panic("close panic") }
