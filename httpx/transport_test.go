package httpx

import (
	"bytes"
	"context"
	"errors"
	"io"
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
	defer func() {
		close(gate)
		srv.Close()
	}()

	// Bulkhead rejects second concurrent call.
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
	bhClient := NewClient(WithBulkhead(bh))
	var wg sync.WaitGroup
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
