# vesforge/resilience

Composable fault-tolerance primitives and `net/http.RoundTripper` middleware for Go and Laravel Go microservices, logistics platforms, and distributed systems.

- **Zero external dependencies** in the core module (`github.com/vesforge/resilience`) — standard library only.
- **Multi-module ready**: the [Laravel Go](https://go.laravel.com) adapter (`laravel/`) lives in an isolated sub-module so plain Go services never pull extra dependencies.
- **Deterministic & race-tested**: injectable `core.Clock` and RNG hooks across sliding windows, circuit breakers, and retry budgets.

## Packages

| Package | Description |
| --- | --- |
| `core` | Sentinel errors (`ErrCircuitOpen`, `ErrBulkheadFull`, `ErrTimeout`, `ErrThrottled`, `ErrBudgetExhausted`, `ErrRetriesExhausted`), `Permanent` error helper, `RetryAfterError`, `Clock`, and `SleepContext` |
| `breaker` | Thread-safe finite state circuit breaker (`Closed` / `Open` / `Half-Open`) with consecutive thresholds, failure ratios, periodic tumbling count windows, bounded half-open probes, and read-only `Snapshot()` |
| `bulkhead` | Bounded semaphore concurrency isolator with `TryAcquire`, optional `MaxWait`, and idempotent release |
| `retry` | Exponential backoff with Full/Equal/No jitter, `Retry-After` overrides, permanent short-circuiting, and token-bucket `Budget` |
| `throttle` | Google SRE client-side adaptive throttling backed by a sliding ring-buffer window |
| `timeout` | Deadline-tightening `WithBudget` helper and local `ErrTimeout` execution wrappers |
| `hedge` | Tail-latency hedged request runner (`Do`, `DoWithDiscard`, `Execute`) with automatic cancellation of slower attempts and optional `retry.Budget` gating |
| `httpx` | Composable `net/http.RoundTripper` and `*http.Client` layering total timeout, throttle, retry, bulkhead, circuit breaker, and per-attempt timeout |
| `laravel` | Thin `go.laravel.com v0.7.0` adapter sub-module (`laravel.Package`, `Protect` middleware, named HTTP clients, `resilience:status` CLI command) |

## Quick Start

```bash
go get github.com/vesforge/resilience
```

```go
budget, _ := retry.NewBudget(retry.BudgetConfig{
    MaxTokens:        50,
    RefillPerSuccess: 0.1,
    MinTokensPerSec:  1,
})
rp, _ := retry.New(retry.Config{
    MaxAttempts: 3,
    BaseDelay:   50 * time.Millisecond,
    MaxDelay:    2 * time.Second,
    Budget:      budget,
})
cb, _ := breaker.New(breaker.Config{
    Name:             "carrier-api",
    FailureThreshold: 5,
    OpenTimeout:      30 * time.Second,
})
bh, _ := bulkhead.New(bulkhead.Config{
    Name:          "carrier-api",
    MaxConcurrent: 20,
})
th, _ := throttle.New(throttle.Config{
    Name: "carrier-api",
    K:    2.0,
})

client := httpx.NewClient(
    httpx.WithTotalTimeout(5*time.Second),
    httpx.WithThrottle(th),
    httpx.WithRetry(rp),
    httpx.WithBulkhead(bh),
    httpx.WithBreaker(cb),
    httpx.WithPerAttemptTimeout(2*time.Second),
)

resp, err := client.Get("https://api.example.com/v1/rates")
```

### Transport Layering Order

`httpx.NewTransport` wraps requests from outer to inner:

```text
TotalTimeout -> AdaptiveThrottle -> Retry -> Bulkhead -> CircuitBreaker -> PerAttemptTimeout -> base.RoundTrip
```

By default, only idempotent methods (`""`/`GET`, `HEAD`, `OPTIONS`, `PUT`, `DELETE`) and requests carrying an `Idempotency-Key` header are retried. Discarded retry responses are drained (up to 64 KiB) and closed to preserve HTTP keep-alive connections. Request timeout contexts stay alive until `resp.Body.Close()` so HTTP/2 and streaming HTTP/1.1 response bodies can be read safely. Custom status classifiers may return `OutcomeRetryableAccept` to retry responses such as per-tenant HTTP 429 without tripping the circuit breaker.

## Roadmap

- **v0.1.0 (Pre-release)**: `core`, `breaker`, `bulkhead`, `retry` (+ token-bucket `Budget`), `throttle` (Google SRE adaptive throttling), `timeout`, `hedge`, `httpx` composable `RoundTripper`, and `laravel/` sub-module (`go.laravel.com v0.7.0`).
- **v0.2.0**: OpenTelemetry/Prometheus hooks, fallback policy helper, and per-host transport registry.

## License

MIT — see [LICENSE](LICENSE).
