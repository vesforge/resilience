// Package resilience integrates vesforge/resilience with Laravel Go applications.
package resilience

import (
	"fmt"
	"net/http"
	"sort"
	"time"

	laravel "go.laravel.com"

	"github.com/vesforge/resilience/breaker"
	"github.com/vesforge/resilience/bulkhead"
	"github.com/vesforge/resilience/httpx"
	"github.com/vesforge/resilience/retry"
	"github.com/vesforge/resilience/throttle"
)

// ClientProfile configures a named resilient HTTP client.
type ClientProfile struct {
	// Base optionally overrides http.DefaultTransport.
	Base http.RoundTripper

	// TotalTimeout bounds the full request including retries.
	TotalTimeout time.Duration

	// PerAttemptTimeout bounds each individual upstream attempt.
	PerAttemptTimeout time.Duration

	// RetryNonIdempotent permits retrying POST/PATCH requests without Idempotency-Key.
	RetryNonIdempotent bool

	// Breaker optionally attaches a circuit breaker.
	Breaker *breaker.Breaker

	// Bulkhead optionally attaches a concurrency bulkhead.
	Bulkhead *bulkhead.Bulkhead

	// Retry optionally attaches a retry policy.
	Retry *retry.Policy

	// Throttle optionally attaches an adaptive throttler.
	Throttle *throttle.Adaptive
}

// Config configures the Laravel Go resilience package adapter.
type Config struct {
	// Clients maps logical downstream names to resilient HTTP client profiles.
	Clients map[string]ClientProfile

	// Breakers optionally registers additional named circuit breakers for status inspection.
	Breakers map[string]*breaker.Breaker

	// Bulkheads optionally registers additional named bulkheads for status inspection.
	Bulkheads map[string]*bulkhead.Bulkhead

	// Throttles optionally registers additional named adaptive throttlers for status inspection.
	Throttles map[string]*throttle.Adaptive
}

var _ laravel.Package = (*Package)(nil)

// Package integrates vesforge/resilience into a Laravel Go application.
type Package struct {
	clients   map[string]*http.Client
	breakers  map[string]*breaker.Breaker
	bulkheads map[string]*bulkhead.Bulkhead
	throttles map[string]*throttle.Adaptive
}

// New creates a Laravel Go Package ready to register in laravel.Options.Packages.
func New(cfg Config) *Package {
	p := &Package{
		clients:   make(map[string]*http.Client, len(cfg.Clients)),
		breakers:  make(map[string]*breaker.Breaker),
		bulkheads: make(map[string]*bulkhead.Bulkhead),
		throttles: make(map[string]*throttle.Adaptive),
	}

	for name, b := range cfg.Breakers {
		if b != nil {
			p.breakers[name] = b
		}
	}
	for name, b := range cfg.Bulkheads {
		if b != nil {
			p.bulkheads[name] = b
		}
	}
	for name, th := range cfg.Throttles {
		if th != nil {
			p.throttles[name] = th
		}
	}

	for name, profile := range cfg.Clients {
		var opts []httpx.Option
		if profile.TotalTimeout > 0 {
			opts = append(opts, httpx.WithTotalTimeout(profile.TotalTimeout))
		}
		if profile.PerAttemptTimeout > 0 {
			opts = append(opts, httpx.WithPerAttemptTimeout(profile.PerAttemptTimeout))
		}
		if profile.RetryNonIdempotent {
			opts = append(opts, httpx.WithRetryNonIdempotent(true))
		}
		if profile.Breaker != nil {
			opts = append(opts, httpx.WithBreaker(profile.Breaker))
			p.breakers[name] = profile.Breaker
		}
		if profile.Bulkhead != nil {
			opts = append(opts, httpx.WithBulkhead(profile.Bulkhead))
			p.bulkheads[name] = profile.Bulkhead
		}
		if profile.Retry != nil {
			opts = append(opts, httpx.WithRetry(profile.Retry))
		}
		if profile.Throttle != nil {
			opts = append(opts, httpx.WithThrottle(profile.Throttle))
			p.throttles[name] = profile.Throttle
		}
		p.clients[name] = &http.Client{
			Transport: httpx.NewTransport(profile.Base, opts...),
		}
	}

	return p
}

// Register wires the resilience:status CLI command into app.
func (p *Package) Register(app *laravel.Registrar) error {
	app.Commands(&statusCommand{pkg: p})
	return nil
}

// Client returns the named resilient *http.Client configured in Config.Clients.
func (p *Package) Client(name string) (*http.Client, error) {
	c, ok := p.clients[name]
	if !ok {
		return nil, fmt.Errorf("resilience/laravel: unknown client profile %q", name)
	}
	return c, nil
}

// Breaker returns the named circuit breaker if registered.
func (p *Package) Breaker(name string) (*breaker.Breaker, bool) {
	b, ok := p.breakers[name]
	return b, ok
}

// Bulkhead returns the named bulkhead if registered.
func (p *Package) Bulkhead(name string) (*bulkhead.Bulkhead, bool) {
	b, ok := p.bulkheads[name]
	return b, ok
}

// Throttle returns the named adaptive throttler if registered.
func (p *Package) Throttle(name string) (*throttle.Adaptive, bool) {
	th, ok := p.throttles[name]
	return th, ok
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
