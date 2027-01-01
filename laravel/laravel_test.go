package resilience

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/web"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/httpx"
	"github.com/vesforge/resilience/retry"
	"github.com/vesforge/resilience/throttle"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestInterfaceCompliance(t *testing.T) {
	var _ laravel.Package = New(Config{})
	var _ laravel.Command = (*statusCommand)(nil)
}

func TestPackageClientAndStatusCommand(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cb, err := breaker.New(breaker.Config{Name: "shipping", FailureThreshold: 3})
	if err != nil {
		t.Fatalf("breaker.New: %v", err)
	}
	bh, err := bulkhead.New(bulkhead.Config{Name: "shipping", MaxConcurrent: 4})
	if err != nil {
		t.Fatalf("bulkhead.New: %v", err)
	}
	rp, err := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: retry.JitterNone})
	if err != nil {
		t.Fatalf("retry.New: %v", err)
	}
	th, err := throttle.New(throttle.Config{Name: "shipping", MinRequests: 5})
	if err != nil {
		t.Fatalf("throttle.New: %v", err)
	}

	pkg := New(Config{
		Clients: map[string]ClientProfile{
			"shipping": {
				Breaker:  cb,
				Bulkhead: bh,
				Retry:    rp,
				Throttle: th,
			},
		},
	})

	client, err := pkg.Client("shipping")
	if err != nil {
		t.Fatalf("pkg.Client: %v", err)
	}
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("client.Get: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || calls.Load() != 2 {
		t.Fatalf("got status=%d calls=%d, want 200/2", resp.StatusCode, calls.Load())
	}

	if _, err := pkg.Client("unknown"); err == nil {
		t.Fatal("expected error for unknown client")
	}
	if got, ok := pkg.Breaker("shipping"); !ok || got != cb {
		t.Fatal("expected registered breaker")
	}
	if got, ok := pkg.Bulkhead("shipping"); !ok || got != bh {
		t.Fatal("expected registered bulkhead")
	}
	if got, ok := pkg.Throttle("shipping"); !ok || got != th {
		t.Fatal("expected registered throttle")
	}

	app, err := laravel.New(laravel.Options{
		Env:      config.NewEnv(nil),
		Packages: []laravel.Package{pkg},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer func() { _ = app.Close() }()

	var stdout, stderr bytes.Buffer
	c := console.New(nil, &stdout, &stderr)
	if err := app.Call(app.Context(context.Background()), c, "resilience:status"); err != nil {
		t.Fatalf("app.Call resilience:status: %v", err)
	}
	out := stdout.String()
	for _, want := range []string{"Breaker", "shipping", "closed", "Bulkhead", "Throttle"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in status output:\n%s", want, out)
		}
	}

	// Empty package prints informational message.
	emptyCmd := &statusCommand{pkg: New(Config{})}
	stdout.Reset()
	stderr.Reset()
	if err := emptyCmd.Run(context.Background(), console.New(nil, &stdout, &stderr)); err != nil {
		t.Fatalf("empty status command: %v", err)
	}
	if !strings.Contains(stderr.String(), "No resilience components registered.") {
		t.Fatalf("expected empty notice, got stderr=%q stdout=%q", stderr.String(), stdout.String())
	}
}

func TestProtectMiddleware(t *testing.T) {
	newReq := func() *web.Request {
		r := httptest.NewRequest(http.MethodGet, "/orders", nil)
		return web.NewRequest(r)
	}

	t.Run("pass through 200", func(t *testing.T) {
		cb, _ := breaker.New(breaker.Config{FailureThreshold: 2})
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
		mw := Protect{Breaker: cb, Bulkhead: bh, Timeout: time.Second}
		resp := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK, Body: []byte("ok")}
		})
		if resp.Status != http.StatusOK {
			t.Fatalf("got status %d, want 200", resp.Status)
		}
	})

	t.Run("bulkhead full returns 503 with Retry-After", func(t *testing.T) {
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
		release, _ := bh.Acquire(context.Background())
		defer release()

		mw := Protect{Bulkhead: bh}
		resp := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK}
		})
		if resp.Status != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" {
			t.Fatalf("got status=%d Retry-After=%q", resp.Status, resp.Header.Get("Retry-After"))
		}
	})

	t.Run("breaker opens on 500 and returns 503", func(t *testing.T) {
		cb, _ := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: time.Minute})
		mw := Protect{Breaker: cb}
		resp1 := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusInternalServerError}
		})
		if resp1.Status != http.StatusInternalServerError {
			t.Fatalf("first resp got %d, want 500", resp1.Status)
		}
		resp2 := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK}
		})
		if resp2.Status != http.StatusServiceUnavailable {
			t.Fatalf("second resp got %d, want 503", resp2.Status)
		}
	})

	t.Run("timeout returns 504", func(t *testing.T) {
		cb, _ := breaker.New(breaker.Config{FailureThreshold: 2})
		mw := Protect{Breaker: cb, Timeout: 20 * time.Millisecond}
		resp := mw.Handle(newReq(), func(r *web.Request) *web.Response {
			<-r.Context().Done()
			return &web.Response{Status: http.StatusOK}
		})
		if resp.Status != http.StatusGatewayTimeout {
			t.Fatalf("got status %d, want 504", resp.Status)
		}
	})

	t.Run("panic in HalfOpen does not wedge breaker", func(t *testing.T) {
		clk := newFakeClock()
		cb, _ := breaker.New(breaker.Config{
			FailureThreshold:  1,
			OpenTimeout:       10 * time.Millisecond,
			HalfOpenMaxProbes: 1,
			Clock:             clk,
		})
		mw := Protect{Breaker: cb}
		// Trip breaker open.
		_ = mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusInternalServerError}
		})
		clk.Advance(15 * time.Millisecond)

		var recovered bool
		func() {
			defer func() {
				if recover() != nil {
					recovered = true
				}
			}()
			_ = mw.Handle(newReq(), func(_ *web.Request) *web.Response {
				panic("handler panic")
			})
		}()
		if !recovered {
			t.Fatal("expected panic to propagate")
		}
		if cb.State() != breaker.StateOpen {
			t.Fatalf("expected HalfOpen panic to reopen breaker, got %v", cb.State())
		}
	})

	t.Run("breaker checked before bulkhead and wait deadline maps to 504", func(t *testing.T) {
		cb, _ := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: time.Minute})
		_ = cb.Execute(context.Background(), func(context.Context) error { return http.ErrAbortHandler })
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1, MaxWait: time.Second})
		release, _ := bh.Acquire(context.Background())
		defer release()

		mw := Protect{Breaker: cb, Bulkhead: bh}
		resp := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK}
		})
		if resp.Status != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "" {
			t.Fatalf("expected open breaker 503 without Retry-After, got status=%d Retry-After=%q", resp.Status, resp.Header.Get("Retry-After"))
		}

		// Bulkhead wait hitting request context deadline returns 504.
		mwBH := Protect{Bulkhead: bh}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()
		r := httptest.NewRequest(http.MethodGet, "/orders", nil).WithContext(ctx)
		respTimeout := mwBH.Handle(web.NewRequest(r), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK}
		})
		if respTimeout.Status != http.StatusGatewayTimeout {
			t.Fatalf("expected 504 on bulkhead wait DeadlineExceeded, got %d", respTimeout.Status)
		}
	})

	t.Run("custom allowlist IsFailure panic reopens HalfOpen breaker", func(t *testing.T) {
		clk := newFakeClock()
		errUpstream := errors.New("upstream")
		cb, err := breaker.New(breaker.Config{
			FailureThreshold:  1,
			OpenTimeout:       10 * time.Millisecond,
			HalfOpenMaxProbes: 1,
			Clock:             clk,
			IsFailure:         func(err error) bool { return errors.Is(err, errUpstream) },
		})
		if err != nil {
			t.Fatalf("breaker.New: %v", err)
		}
		_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
		clk.Advance(15 * time.Millisecond)

		mw := Protect{Breaker: cb}
		var recovered bool
		func() {
			defer func() {
				if recover() != nil {
					recovered = true
				}
			}()
			_ = mw.Handle(newReq(), func(_ *web.Request) *web.Response {
				panic("handler panic")
			})
		}()
		if !recovered {
			t.Fatal("expected panic to propagate")
		}
		if cb.State() != breaker.StateOpen {
			t.Fatalf("expected HalfOpen panic to reopen breaker even with allowlist IsFailure, got %v", cb.State())
		}
	})

	t.Run("client-canceled request does not close HalfOpen breaker and negative timeout fails closed", func(t *testing.T) {
		clk := newFakeClock()
		cb, err := breaker.New(breaker.Config{
			FailureThreshold:  1,
			OpenTimeout:       10 * time.Millisecond,
			HalfOpenMaxProbes: 1,
			Clock:             clk,
		})
		if err != nil {
			t.Fatalf("breaker.New: %v", err)
		}
		_ = cb.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
		clk.Advance(15 * time.Millisecond)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		r := httptest.NewRequest(http.MethodGet, "/cancel", nil).WithContext(ctx)
		mw := Protect{Breaker: cb}
		resp := mw.Handle(web.NewRequest(r), func(*web.Request) *web.Response {
			return &web.Response{Status: 499}
		})
		if resp.Status != 499 {
			t.Fatalf("expected 499 preserved, got %d", resp.Status)
		}
		if cb.State() == breaker.StateClosed {
			t.Fatal("expected client-canceled request not to close HalfOpen breaker")
		}

		mwNeg := Protect{Timeout: -time.Second}
		respNeg := mwNeg.Handle(newReq(), func(*web.Request) *web.Response {
			t.Fatal("next must not run when Protect.Timeout < 0")
			return &web.Response{Status: http.StatusOK}
		})
		if respNeg.Status != http.StatusGatewayTimeout {
			t.Fatalf("expected 504 for negative Protect.Timeout, got %d", respNeg.Status)
		}
	})

	t.Run("bulkhead rejection does not trip or close custom IsFailure breaker", func(t *testing.T) {
		clk := newFakeClock()
		errUpstream := errors.New("upstream")
		cb, err := breaker.New(breaker.Config{
			FailureThreshold:  2,
			OpenTimeout:       10 * time.Millisecond,
			HalfOpenMaxProbes: 1,
			Clock:             clk,
			IsFailure:         func(err error) bool { return errors.Is(err, errUpstream) },
		})
		if err != nil {
			t.Fatalf("breaker.New: %v", err)
		}
		bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
		release, _ := bh.Acquire(context.Background())
		defer release()

		mw := Protect{Breaker: cb, Bulkhead: bh}
		_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
		resp := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK}
		})
		if resp.Status != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" {
			t.Fatalf("expected 503 Retry-After: 1, got status=%d Retry-After=%q", resp.Status, resp.Header.Get("Retry-After"))
		}
		if cb.Counts().ConsecutiveFailures != 1 || cb.Counts().Requests != 1 {
			t.Fatalf("bulkhead rejection must not touch breaker counts, got %+v", cb.Counts())
		}

		// Also verify bulkhead rejection in HalfOpen does not close the breaker.
		_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
		clk.Advance(15 * time.Millisecond)
		respHO := mw.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusOK}
		})
		if respHO.Status != http.StatusServiceUnavailable || respHO.Header.Get("Retry-After") != "1" {
			t.Fatalf("expected 503 Retry-After: 1 in HalfOpen, got status=%d Retry-After=%q", respHO.Status, respHO.Header.Get("Retry-After"))
		}
		if cb.State() != breaker.StateHalfOpen {
			t.Fatalf("bulkhead rejection in HalfOpen must not close breaker, got %v", cb.State())
		}
	})

	t.Run("custom allowlist IsFailure still trips on 500 and 504 timeout", func(t *testing.T) {
		errUpstream := errors.New("custom-upstream")
		cb, err := breaker.New(breaker.Config{
			FailureThreshold: 1,
			OpenTimeout:      time.Minute,
			IsFailure:        func(err error) bool { return errors.Is(err, errUpstream) },
		})
		if err != nil {
			t.Fatalf("breaker.New: %v", err)
		}
		mw500 := Protect{Breaker: cb}
		resp := mw500.Handle(newReq(), func(_ *web.Request) *web.Response {
			return &web.Response{Status: http.StatusInternalServerError}
		})
		if resp.Status != http.StatusInternalServerError || cb.State() != breaker.StateOpen {
			t.Fatalf("expected 500 to trip allowlist breaker open, got status=%d state=%v", resp.Status, cb.State())
		}

		cb2, _ := breaker.New(breaker.Config{
			FailureThreshold: 1,
			OpenTimeout:      time.Minute,
			IsFailure:        func(err error) bool { return errors.Is(err, errUpstream) },
		})
		mwTO := Protect{Breaker: cb2, Timeout: 15 * time.Millisecond}
		respTO := mwTO.Handle(newReq(), func(r *web.Request) *web.Response {
			<-r.Context().Done()
			return &web.Response{Status: http.StatusOK}
		})
		if respTO.Status != http.StatusGatewayTimeout || cb2.State() != breaker.StateOpen {
			t.Fatalf("expected 504 timeout to trip allowlist breaker open, got status=%d state=%v", respTO.Status, cb2.State())
		}
	})
}

func TestPackageCopyCollisionAndNilSafety(t *testing.T) {
	explicitCB, _ := breaker.New(breaker.Config{Name: "explicit"})
	profileCB, _ := breaker.New(breaker.Config{Name: "profile"})
	pkg := New(Config{
		Breakers: map[string]*breaker.Breaker{"svc": explicitCB},
		Clients: map[string]ClientProfile{
			"svc": {Breaker: profileCB},
		},
	})

	if got, ok := pkg.Breaker("svc"); !ok || got != explicitCB {
		t.Fatal("expected explicit breaker entry to be preserved on key collision")
	}

	c1, err := pkg.Client("svc")
	if err != nil {
		t.Fatalf("pkg.Client: %v", err)
	}
	c1.Timeout = 5 * time.Second
	c2, err := pkg.Client("svc")
	if err != nil {
		t.Fatalf("pkg.Client 2: %v", err)
	}
	if c2.Timeout != 0 {
		t.Fatalf("expected Client to return a shallow copy, got shared Timeout=%v", c2.Timeout)
	}

	var nilPkg *Package
	if err := nilPkg.Register(nil); err != nil {
		t.Fatalf("nil Register: %v", err)
	}
	if _, err := nilPkg.Client("x"); err == nil {
		t.Fatal("expected error from nil Package.Client")
	}
	if _, ok := nilPkg.Breaker("x"); ok {
		t.Fatal("expected false from nil Package.Breaker")
	}
	if _, ok := nilPkg.Bulkhead("x"); ok {
		t.Fatal("expected false from nil Package.Bulkhead")
	}
	if _, ok := nilPkg.Throttle("x"); ok {
		t.Fatal("expected false from nil Package.Throttle")
	}

	// Protect.Handle guards nil request.
	if resp := (Protect{}).Handle(nil, func(*web.Request) *web.Response { return nil }); resp.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 on nil request, got %d", resp.Status)
	}
}

func TestClientProfileOptionsAndDisableReplayBuffering(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if r.URL.Path == "/retry-post" && n == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if r.URL.Path == "/stream-once" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	rp, _ := retry.New(retry.Config{MaxAttempts: 2, BaseDelay: time.Millisecond, Jitter: retry.JitterNone})
	pkg := New(Config{
		Clients: map[string]ClientProfile{
			"custom": {
				TotalTimeout:       2 * time.Second,
				PerAttemptTimeout:  time.Second,
				RetryNonIdempotent: true,
				MaxReplayBodyBytes: 1024,
				Retry:              rp,
				StatusClassifier: func(code int) httpx.Outcome {
					if code == http.StatusTooManyRequests {
						return httpx.OutcomeRetryableAccept
					}
					return httpx.DefaultStatusClassifier(code)
				},
			},
			"stream-once": {
				DisableReplayBuffering: true,
				Retry:                  rp,
			},
		},
	})

	customClient, err := pkg.Client("custom")
	if err != nil {
		t.Fatalf("pkg.Client(custom): %v", err)
	}
	resp, err := customClient.Post(srv.URL+"/retry-post", "text/plain", strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("custom POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || attempts.Load() != 2 {
		t.Fatalf("expected retried POST 200 after 2 attempts, got status=%d attempts=%d", resp.StatusCode, attempts.Load())
	}

	attempts.Store(0)
	streamClient, err := pkg.Client("stream-once")
	if err != nil {
		t.Fatalf("pkg.Client(stream-once): %v", err)
	}
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/stream-once", strings.NewReader("stream"))
	req.GetBody = nil
	resp2, err := streamClient.Do(req)
	if err != nil {
		t.Fatalf("stream-once PUT: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusServiceUnavailable || attempts.Load() != 1 {
		t.Fatalf("DisableReplayBuffering must stream once without retry: status=%d attempts=%d", resp2.StatusCode, attempts.Load())
	}
}
