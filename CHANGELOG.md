# Changelog

All notable changes to `vesforge/resilience` are documented in this file.

## [Unreleased]

### Added
- `core`: sentinel errors, `Permanent` error wrapper, `RetryAfterError`, `Clock`, and leak-safe `SleepContext`.
- `breaker`: thread-safe circuit breaker (`Closed`, `Open`, `Half-Open`) with consecutive thresholds, failure ratio, rolling window, and bounded half-open probes.
- `bulkhead`: semaphore concurrency isolator with optional `MaxWait` and idempotent slot release.
- `retry`: exponential backoff with Full/Equal/No jitter, `Retry-After` overrides, permanent short-circuiting, and token-bucket `Budget`.
- `throttle`: Google SRE client-side adaptive throttling with sliding ring-buffer window.
- `timeout`: deadline-tightening `WithBudget` helper and local `ErrTimeout` execution wrappers.
- `hedge`: tail-latency hedged request execution with automatic cancellation and optional budget gating.
- `httpx`: composable `net/http.RoundTripper` and `*http.Client` with body replay safety and keep-alive draining.
- `laravel`: isolated `go.laravel.com v0.7.0` adapter with named HTTP clients, `Protect` middleware, and `resilience:status` CLI command.
