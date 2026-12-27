package resilience

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/web"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/retry"
	"github.com/vesforge/resilience/throttle"
)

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
}
