package resilience

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.laravel.com/web"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/timeout"
)

// Protect is a Laravel Go HTTP middleware that guards downstream handlers with
// an optional bulkhead, circuit breaker, and request timeout budget.
type Protect struct {
	// Bulkhead limits concurrent requests reaching the handler.
	// When saturated, Protect responds with 503 Service Unavailable and Retry-After: 1.
	Bulkhead *bulkhead.Bulkhead

	// Breaker fails fast with 503 Service Unavailable when open.
	// Handler responses with status >= 500 count as breaker failures.
	Breaker *breaker.Breaker

	// Timeout bounds handler execution time. When exceeded locally, Protect
	// returns 504 Gateway Timeout.
	Timeout time.Duration
}

// Handle executes the middleware pipeline around next.
func (m Protect) Handle(r *web.Request, next web.Next) *web.Response {
	if r == nil || r.Request == nil {
		return plainError(http.StatusBadRequest, "invalid request")
	}

	if m.Bulkhead != nil {
		release, err := m.Bulkhead.Acquire(r.Context())
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return plainError(http.StatusRequestTimeout, "request canceled")
			}
			resp := plainError(http.StatusServiceUnavailable, "service busy")
			resp.Header.Set("Retry-After", "1")
			return resp
		}
		defer release()
	}

	var done func(error)
	if m.Breaker != nil {
		var err error
		done, err = m.Breaker.Allow()
		if err != nil {
			return plainError(http.StatusServiceUnavailable, "circuit breaker open")
		}
	}

	parentCtx := r.Context()
	if m.Timeout > 0 {
		tCtx, cancel := timeout.WithBudget(parentCtx, m.Timeout)
		defer cancel()
		r = r.WithHTTP(r.Request.WithContext(tCtx))
	}

	resp := next(r)

	if m.Timeout > 0 && errors.Is(r.Context().Err(), context.DeadlineExceeded) && parentCtx.Err() == nil {
		if done != nil {
			done(context.DeadlineExceeded)
		}
		return plainError(http.StatusGatewayTimeout, "gateway timeout")
	}

	if done != nil {
		if resp != nil && resp.Status >= http.StatusInternalServerError {
			done(errors.New("resilience: server error response"))
		} else {
			done(nil)
		}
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
