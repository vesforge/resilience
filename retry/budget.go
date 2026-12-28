// Package retry implements exponential backoff with jitter, Retry-After
// overrides, permanent error short-circuiting, and token-bucket retry budgets.
package retry

import (
	"math"
	"sync"
	"time"

	"github.com/vesforge/resilience/core"
)

// BudgetConfig configures a token-bucket Budget shared across retries or hedges.
type BudgetConfig struct {
	// MaxTokens is the bucket capacity and initial balance. Defaults to 100.
	// Values strictly between 0 and 1.0 are rejected because a single token
	// could never be consumed.
	MaxTokens float64

	// RefillPerSuccess adds tokens for each successful operation (for example 0.1
	// caps retries at roughly 10% of successful traffic). Defaults to 0.1 unless
	// DisableSuccessRefill is true.
	RefillPerSuccess float64

	// DisableSuccessRefill disables token refills on RecordSuccess even when
	// RefillPerSuccess is 0.
	DisableSuccessRefill bool

	// MinTokensPerSec sets a time-based floor refill rate so low-traffic services
	// can still perform minimal retries. Defaults to 1.0 unless
	// DisableFloorRefill is true.
	MinTokensPerSec float64

	// DisableFloorRefill disables time-based floor refills even when
	// MinTokensPerSec is 0.
	DisableFloorRefill bool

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
	if math.IsNaN(cfg.MaxTokens) || math.IsInf(cfg.MaxTokens, 0) || cfg.MaxTokens < 0 {
		return nil, core.InvalidConfigf("budget max tokens must be finite and non-negative, got %v", cfg.MaxTokens)
	}
	if cfg.MaxTokens > 0 && cfg.MaxTokens < 1.0 {
		return nil, core.InvalidConfigf("budget max tokens must be 0 (default) or >= 1.0, got %v", cfg.MaxTokens)
	}
	if math.IsNaN(cfg.RefillPerSuccess) || math.IsInf(cfg.RefillPerSuccess, 0) || cfg.RefillPerSuccess < 0 {
		return nil, core.InvalidConfigf("budget refill per success must be finite and non-negative, got %v", cfg.RefillPerSuccess)
	}
	if math.IsNaN(cfg.MinTokensPerSec) || math.IsInf(cfg.MinTokensPerSec, 0) || cfg.MinTokensPerSec < 0 {
		return nil, core.InvalidConfigf("budget min tokens per sec must be finite and non-negative, got %v", cfg.MinTokensPerSec)
	}
	if cfg.MaxTokens == 0 {
		cfg.MaxTokens = 100
	}
	if cfg.DisableSuccessRefill {
		cfg.RefillPerSuccess = 0
	} else if cfg.RefillPerSuccess == 0 {
		cfg.RefillPerSuccess = 0.1
	}
	if cfg.DisableFloorRefill {
		cfg.MinTokensPerSec = 0
	} else if cfg.MinTokensPerSec == 0 {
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
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillTimeLocked(now)
	b.tokens += b.cfg.RefillPerSuccess
	if b.tokens > b.cfg.MaxTokens {
		b.tokens = b.cfg.MaxTokens
	}
}

// TryConsume refills time-based tokens and attempts to withdraw one token.
func (b *Budget) TryConsume() bool {
	if b == nil {
		return true
	}
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillTimeLocked(now)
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
	now := b.cfg.Clock.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillTimeLocked(now)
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
