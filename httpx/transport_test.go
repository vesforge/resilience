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
	buf, fits, err := bufferRequestBody(io.NopCloser(bytes.NewBufferString("abc")), math.MaxInt64)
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

type panicCloseBody struct{}

func (panicCloseBody) Read([]byte) (int, error) { return 0, io.EOF }
func (panicCloseBody) Close() error             { panic("close panic") }
