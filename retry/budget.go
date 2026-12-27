// Package retry implements exponential backoff with jitter, Retry-After
// overrides, permanent error short-circuiting, and token-bucket retry budgets.
package retry

import (
	"sync"
	"time"

	"github.com/vesforge/resilience/core"
)

// BudgetConfig configures a token-bucket Budget shared across retries or hedges.
type BudgetConfig struct {
	// MaxTokens is the bucket capacity and initial balance. Defaults to 100.
	MaxTokens float64

	// RefillPerSuccess adds tokens for each successful operation (for example 0.1
	// caps retries at roughly 10% of successful traffic). Defaults to 0.1.
	RefillPerSuccess float64

	// MinTokensPerSec sets a time-based floor refill rate so low-traffic services
	// can still perform minimal retries. Defaults to 1.0.
	MinTokensPerSec float64

	// Clock abstracts time access. Defaults to core.RealClock{}.
	Clock core.Clock
}

// Budget is a thread-safe token bucket that bounds retry or hedge amplification.
type Budget struct {
	cfg BudgetConfig

	mu         sync.Mutex
	tokens     float64
	lastRefill time.Time
}

// NewBudget creates and validates a Budget.
func NewBudget(cfg BudgetConfig) (*Budget, error) {
	if cfg.MaxTokens < 0 {
		return nil, core.InvalidConfigf("budget max tokens must be non-negative")
	}
	if cfg.RefillPerSuccess < 0 {
		return nil, core.InvalidConfigf("budget refill per success must be non-negative")
	}
	if cfg.MinTokensPerSec < 0 {
		return nil, core.InvalidConfigf("budget min tokens per sec must be non-negative")
	}
	if cfg.MaxTokens == 0 {
		cfg.MaxTokens = 100
	}
	if cfg.RefillPerSuccess == 0 {
		cfg.RefillPerSuccess = 0.1
	}
	if cfg.MinTokensPerSec == 0 {
		cfg.MinTokensPerSec = 1.0
	}
	if cfg.Clock == nil {
		cfg.Clock = core.RealClock{}
	}

	return &Budget{
		cfg:        cfg,
		tokens:     cfg.MaxTokens,
		lastRefill: cfg.Clock.Now(),
	}, nil
}

// RecordSuccess credits RefillPerSuccess tokens up to MaxTokens.
func (b *Budget) RecordSuccess() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.refillTimeLocked(b.cfg.Clock.Now())
	b.tokens += b.cfg.RefillPerSuccess
	if b.tokens > b.cfg.MaxTokens {
		b.tokens = b.cfg.MaxTokens
	}
	b.mu.Unlock()
}

// TryConsume refills time-based tokens and attempts to withdraw one token.
func (b *Budget) TryConsume() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillTimeLocked(b.cfg.Clock.Now())
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

// Tokens returns the current token balance after applying time-based refill.
func (b *Budget) Tokens() float64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillTimeLocked(b.cfg.Clock.Now())
	return b.tokens
}

func (b *Budget) refillTimeLocked(now time.Time) {
	if now.After(b.lastRefill) {
		elapsed := now.Sub(b.lastRefill).Seconds()
		b.tokens += elapsed * b.cfg.MinTokensPerSec
		if b.tokens > b.cfg.MaxTokens {
			b.tokens = b.cfg.MaxTokens
		}
		b.lastRefill = now
	}
}
