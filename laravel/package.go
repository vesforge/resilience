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

	// MaxReplayBodyBytes caps request body bytes buffered for retries when
	// req.GetBody is nil. Zero uses the httpx default (1 MiB) unless
	// DisableReplayBuffering is true.
	MaxReplayBodyBytes int64

	// DisableReplayBuffering disables in-memory request body buffering when
	// req.GetBody is nil (equivalent to httpx.WithMaxReplayBodyBytes(0)).
	DisableReplayBuffering bool

	// StatusClassifier optionally overrides HTTP status code outcome classification.
	StatusClassifier func(statusCode int) httpx.Outcome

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
	// If a key collides with a name in Clients carrying a different instance, the
	// explicitly registered entry is preserved rather than overwritten.
	Breakers map[string]*breaker.Breaker

	// Bulkheads optionally registers additional named bulkheads for status inspection.
	// If a key collides with a name in Clients carrying a different instance, the
	// explicitly registered entry is preserved rather than overwritten.
	Bulkheads map[string]*bulkhead.Bulkhead

	// Throttles optionally registers additional named adaptive throttlers for status inspection.
	// If a key collides with a name in Clients carrying a different instance, the
	// explicitly registered entry is preserved rather than overwritten.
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
		if profile.TotalTimeout != 0 {
			opts = append(opts, httpx.WithTotalTimeout(profile.TotalTimeout))
		}
		if profile.PerAttemptTimeout != 0 {
			opts = append(opts, httpx.WithPerAttemptTimeout(profile.PerAttemptTimeout))
		}
		if profile.RetryNonIdempotent {
			opts = append(opts, httpx.WithRetryNonIdempotent(true))
		}
		if profile.DisableReplayBuffering {
			opts = append(opts, httpx.WithMaxReplayBodyBytes(0))
		} else if profile.MaxReplayBodyBytes > 0 {
			opts = append(opts, httpx.WithMaxReplayBodyBytes(profile.MaxReplayBodyBytes))
		}
		if profile.StatusClassifier != nil {
			opts = append(opts, httpx.WithStatusClassifier(profile.StatusClassifier))
		}
		if profile.Breaker != nil {
			opts = append(opts, httpx.WithBreaker(profile.Breaker))
			if _, exists := p.breakers[name]; !exists {
				p.breakers[name] = profile.Breaker
			}
		}
		if profile.Bulkhead != nil {
			opts = append(opts, httpx.WithBulkhead(profile.Bulkhead))
			if _, exists := p.bulkheads[name]; !exists {
				p.bulkheads[name] = profile.Bulkhead
			}
		}
		if profile.Retry != nil {
			opts = append(opts, httpx.WithRetry(profile.Retry))
		}
		if profile.Throttle != nil {
			opts = append(opts, httpx.WithThrottle(profile.Throttle))
			if _, exists := p.throttles[name]; !exists {
				p.throttles[name] = profile.Throttle
			}
		}
		p.clients[name] = &http.Client{
			Transport: httpx.NewTransport(profile.Base, opts...),
		}
	}

	return p
}

// Register wires the resilience:status CLI command into app.
func (p *Package) Register(app *laravel.Registrar) error {
	if p == nil || app == nil {
		return nil
	}
	app.Commands(&statusCommand{pkg: p})
	return nil
}

// Client returns a shallow copy of the named resilient *http.Client configured
// in Config.Clients so callers may customize Timeout, Jar, or CheckRedirect safely.
func (p *Package) Client(name string) (*http.Client, error) {
	if p == nil {
		return nil, fmt.Errorf("resilience/laravel: unknown client profile %q", name)
	}
	c, ok := p.clients[name]
	if !ok {
		return nil, fmt.Errorf("resilience/laravel: unknown client profile %q", name)
	}
	return &http.Client{Transport: c.Transport}, nil
}

// Breaker returns the named circuit breaker if registered.
func (p *Package) Breaker(name string) (*breaker.Breaker, bool) {
	if p == nil {
		return nil, false
	}
	b, ok := p.breakers[name]
	return b, ok
}

// Bulkhead returns the named bulkhead if registered.
func (p *Package) Bulkhead(name string) (*bulkhead.Bulkhead, bool) {
	if p == nil {
		return nil, false
	}
	b, ok := p.bulkheads[name]
	return b, ok
}

// Throttle returns the named adaptive throttler if registered.
func (p *Package) Throttle(name string) (*throttle.Adaptive, bool) {
	if p == nil {
		return nil, false
	}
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
