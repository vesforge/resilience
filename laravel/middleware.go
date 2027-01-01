package resilience

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.laravel.com/web"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/timeout"
)

// Protect is a Laravel Go HTTP middleware that guards downstream handlers with
// an optional circuit breaker, bulkhead, and request timeout budget.
type Protect struct {
	// Breaker fails fast with 503 Service Unavailable when open.
	// Handler responses with status >= 500 and panics count as breaker failures.
	Breaker *breaker.Breaker

	// Bulkhead limits concurrent requests reaching the handler.
	// When saturated, Protect responds with 503 Service Unavailable and Retry-After: 1.
	// Wait deadline expiration responds with 504 Gateway Timeout.
	Bulkhead *bulkhead.Bulkhead

	// Timeout bounds buffered handler execution time. The timeout context is
	// canceled when Handle returns (so streaming/proxy responses must manage
	// their own upstream context deadline). When exceeded locally, Protect
	// returns 504 Gateway Timeout.
	Timeout time.Duration
}

// Handle executes the middleware pipeline around next.
func (m Protect) Handle(r *web.Request, next web.Next) *web.Response {
	if r == nil || r.Request == nil {
		return plainError(http.StatusBadRequest, "invalid request")
	}

	if m.Breaker != nil && m.Breaker.State() == breaker.StateOpen {
		return plainError(http.StatusServiceUnavailable, "circuit breaker open")
	}

	parentCtx := r.Context()
	if m.Timeout < 0 {
		return plainError(http.StatusGatewayTimeout, "gateway timeout")
	}
	if m.Timeout > 0 {
		tCtx, cancel := timeout.WithBudget(parentCtx, m.Timeout)
		defer cancel()
		r = r.WithHTTP(r.Request.WithContext(tCtx))
	}

	if m.Bulkhead != nil {
		release, err := m.Bulkhead.Acquire(r.Context())
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return plainError(http.StatusRequestTimeout, "request canceled")
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return plainError(http.StatusGatewayTimeout, "gateway timeout")
			}
			resp := plainError(http.StatusServiceUnavailable, "service busy")
			resp.Header.Set("Retry-After", "1")
			return resp
		}
		defer release()
	}

	run := func(ctx context.Context) (*web.Response, error) {
		resp := next(r)
		if m.Timeout > 0 && errors.Is(ctx.Err(), context.DeadlineExceeded) && parentCtx.Err() == nil {
			return plainError(http.StatusGatewayTimeout, "gateway timeout"), breaker.ForceFailure(fmt.Errorf("%w: %w", core.ErrTimeout, context.DeadlineExceeded))
		}
		if errors.Is(parentCtx.Err(), context.Canceled) {
			return resp, breaker.Ignore(context.Canceled)
		}
		if resp != nil && resp.Status >= http.StatusInternalServerError {
			return resp, breaker.ForceFailure(errors.New("resilience: server error response"))
		}
		return resp, nil
	}

	if m.Breaker == nil {
		resp, _ := run(r.Context())
		return resp
	}

	resp, err := breaker.Do(r.Context(), m.Breaker, run)
	if errors.Is(err, core.ErrCircuitOpen) && resp == nil {
		return plainError(http.StatusServiceUnavailable, "circuit breaker open")
	}
	return resp
}

func plainError(status int, msg string) *web.Response {
	return &web.Response{
		Status: status,
		Header: http.Header{"Content-Type": []string{"text/plain; charset=utf-8"}},
		Body:   []byte(msg + "\n"),
	}
}
