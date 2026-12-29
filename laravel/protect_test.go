package resilience

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.laravel.com/web"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
)

func TestProtectClientCancelDoesNotTripBreaker(t *testing.T) {
	cb, _ := breaker.New(breaker.Config{FailureThreshold: 1})
	mw := Protect{Breaker: cb}
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequest(http.MethodGet, "/x", nil).WithContext(ctx)
	_ = mw.Handle(web.NewRequest(r), func(*web.Request) *web.Response {
		cancel() // client disconnects, handler surfaces a 500
		return &web.Response{Status: http.StatusInternalServerError}
	})
	if cb.State() != breaker.StateClosed {
		t.Fatalf("client disconnect tripped breaker: %v", cb.State())
	}
}

func TestProtectTimeoutBoundsBulkheadWait(t *testing.T) {
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1, MaxWait: 5 * time.Second})
	rel, _ := bh.Acquire(context.Background())
	defer rel()
	mw := Protect{Bulkhead: bh, Timeout: 30 * time.Millisecond}
	r := httptest.NewRequest(http.MethodGet, "/x", nil)
	start := time.Now()
	resp := mw.Handle(web.NewRequest(r), func(*web.Request) *web.Response {
		return &web.Response{Status: http.StatusOK}
	})
	if resp.Status != http.StatusGatewayTimeout || time.Since(start) > 2*time.Second {
		t.Fatalf("status=%d elapsed=%v", resp.Status, time.Since(start))
	}
}

func TestProtectNegativeTimeoutDoesNotTakeBulkheadSlot(t *testing.T) {
	bh, _ := bulkhead.New(bulkhead.Config{MaxConcurrent: 1})
	var called atomic.Bool
	mw := Protect{Bulkhead: bh, Timeout: -1}
	r := httptest.NewRequest(http.MethodGet, "/x", nil)
	resp := mw.Handle(web.NewRequest(r), func(*web.Request) *web.Response {
		called.Store(true)
		return &web.Response{Status: http.StatusOK}
	})
	if resp.Status != http.StatusGatewayTimeout || called.Load() || bh.InFlight() != 0 {
		t.Fatalf("status=%d called=%v inflight=%d", resp.Status, called.Load(), bh.InFlight())
	}
}
