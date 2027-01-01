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

type countingBody struct {
	r      io.Reader
	reads  atomic.Int32
	closed atomic.Bool
}

func newCountingBody(s string) *countingBody { return &countingBody{r: strings.NewReader(s)} }

func (b *countingBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.r.Read(p)
}

func (b *countingBody) Close() error { b.closed.Store(true); return nil }

func okBase() http.RoundTripper {
	return roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})
}

func TestLazyBufferingAfterAdmission(t *testing.T) {
	rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond})

	t.Run("saturated bulkhead does not read body", func(t *testing.T) {
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
		rel, _ := bh.Acquire(context.Background())
		defer rel()
		tr := NewTransport(okBase(), WithRetry(rp), WithBulkhead(bh))
		body := newCountingBody("payload")
		req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
		_, err := tr.RoundTrip(req)
		if !errors.Is(err, core.ErrBulkheadFull) {
			t.Fatalf("err=%v", err)
		}
		if body.reads.Load() != 0 || !body.closed.Load() {
			t.Fatalf("reads=%d closed=%v", body.reads.Load(), body.closed.Load())
		}
	})

	t.Run("open breaker does not read body", func(t *testing.T) {
		cb, _ := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: time.Hour})
		_ = cb.Execute(context.Background(), func(context.Context) error { return errors.New("x") })
		tr := NewTransport(okBase(), WithRetry(rp), WithBreaker(cb))
		body := newCountingBody("payload")
		req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
		_, err := tr.RoundTrip(req)
		if !errors.Is(err, core.ErrCircuitOpen) || body.reads.Load() != 0 || !body.closed.Load() {
			t.Fatalf("err=%v reads=%d closed=%v", err, body.reads.Load(), body.closed.Load())
		}
	})

	t.Run("GetBody unused on attempt 1", func(t *testing.T) {
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
		rel, _ := bh.Acquire(context.Background())
		defer rel()
		tr := NewTransport(okBase(), WithRetry(rp), WithBulkhead(bh))
		body := newCountingBody("payload")
		req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
		var calls int
		req.GetBody = func() (io.ReadCloser, error) { calls++; return io.NopCloser(strings.NewReader("p")), nil }
		_, _ = tr.RoundTrip(req)
		if calls != 0 || !body.closed.Load() {
			t.Fatalf("GetBody calls=%d closed=%v", calls, body.closed.Load())
		}
	})

	t.Run("replays buffered body on retry", func(t *testing.T) {
		var seen []string
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(r.Body)
			seen = append(seen, string(b))
			code := http.StatusServiceUnavailable
			if len(seen) == 2 {
				code = http.StatusOK
			}
			return &http.Response{StatusCode: code, Body: http.NoBody}, nil
		}), WithRetry(rp))
		req, _ := http.NewRequest(http.MethodPut, "http://x/", newCountingBody("hello"))
		resp, err := tr.RoundTrip(req)
		if err != nil || resp.StatusCode != 200 || len(seen) != 2 || seen[0] != "hello" || seen[1] != "hello" {
			t.Fatalf("resp=%v err=%v seen=%v", resp, err, seen)
		}
	})

	t.Run("zero max replay streams without retry", func(t *testing.T) {
		attempts := 0
		var got string
		tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts++
			b, _ := io.ReadAll(r.Body)
			got = string(b)
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		}), WithRetry(rp), WithMaxReplayBodyBytes(0))
		req, _ := http.NewRequest(http.MethodPut, "http://x/", newCountingBody("stream"))
		resp, err := tr.RoundTrip(req)
		if err != nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		_ = resp.Body.Close()
		if attempts != 1 || got != "stream" {
			t.Fatalf("attempts=%d got=%q", attempts, got)
		}
	})
}

func TestClassifierCalledOncePerResponse(t *testing.T) {
	cb, _ := breaker.New(breaker.Config{FailureThreshold: 10})
	th, _ := throttle.New(throttle.Config{Window: time.Minute, Buckets: 6, K: 2, MinRequests: 100})
	rp, _ := retry.New(retry.Config{MaxAttempts: 3, BaseDelay: time.Millisecond})
	var calls, responses int
	tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		responses++
		code := 503
		if responses == 2 {
			code = 200
		}
		return &http.Response{StatusCode: code, Body: http.NoBody}, nil
	}), WithBreaker(cb), WithRetry(rp), WithThrottle(th), WithStatusClassifier(func(c int) Outcome {
		calls++
		return DefaultStatusClassifier(c)
	}))
	req, _ := http.NewRequest(http.MethodGet, "http://x/", nil)
	if _, err := tr.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	if calls != responses {
		t.Fatalf("classifier calls=%d responses=%d", calls, responses)
	}
}

type stallBody struct {
	reads  atomic.Int32
	unlock chan struct{}
	closed atomic.Bool
}

func (b *stallBody) Read([]byte) (int, error) {
	b.reads.Add(1)
	<-b.unlock
	return 0, io.EOF
}

func (b *stallBody) Close() error {
	if b.closed.CompareAndSwap(false, true) {
		close(b.unlock)
	}
	return nil
}

func TestDrainSkipsHTTP2AndBoundsTime(t *testing.T) {
	h2 := &stallBody{unlock: make(chan struct{})}
	start := time.Now()
	drainAndClose(context.Background(), &http.Response{ProtoMajor: 2, ContentLength: -1, Body: h2})
	if h2.reads.Load() != 0 || !h2.closed.Load() {
		t.Fatalf("h2 drain read=%d closed=%v", h2.reads.Load(), h2.closed.Load())
	}

	big := &stallBody{unlock: make(chan struct{})}
	drainAndClose(context.Background(), &http.Response{ProtoMajor: 1, ContentLength: 1 << 20, Body: big})
	if big.reads.Load() != 0 || !big.closed.Load() {
		t.Fatalf("large drain read=%d closed=%v", big.reads.Load(), big.closed.Load())
	}

	empty := &stallBody{unlock: make(chan struct{})}
	drainAndClose(context.Background(), &http.Response{ProtoMajor: 1, ContentLength: 0, Body: empty})
	if empty.reads.Load() != 0 || !empty.closed.Load() {
		t.Fatalf("empty drain read=%d closed=%v", empty.reads.Load(), empty.closed.Load())
	}

	// Context cancellation aborts drain promptly without waiting for maxDrainDuration.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	cancelStart := time.Now()
	canceledBody := &stallBody{unlock: make(chan struct{})}
	drainAndClose(ctx, &http.Response{ProtoMajor: 1, ContentLength: -1, Body: canceledBody})
	if !canceledBody.closed.Load() || time.Since(cancelStart) >= maxDrainDuration {
		t.Fatalf("expected ctx cancel to abort drain early: closed=%v elapsed=%v", canceledBody.closed.Load(), time.Since(cancelStart))
	}

	slow := &stallBody{unlock: make(chan struct{})}
	drainAndClose(context.Background(), &http.Response{ProtoMajor: 1, ContentLength: -1, Body: slow})
	if !slow.closed.Load() || time.Since(start) > 3*time.Second {
		t.Fatalf("slow drain unbounded: closed=%v elapsed=%v", slow.closed.Load(), time.Since(start))
	}
}
