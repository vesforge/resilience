# Changelog

All notable changes to `vesforge/resilience` are documented in this file.

## [Unreleased]

### Added
- `breaker`: atomic read-only `Snapshot() (State, Counts)`.
- `bulkhead`: non-blocking `TryAcquire() (func(), bool)` and nil-receiver safety on `Execute`.
- `hedge`: `DoWithDiscard` for releasing winning-race losing values and `(*Hedger).Execute`.
- `httpx`: `OutcomeRetryableAccept` for retrying responses (such as per-tenant HTTP 429) without recording circuit breaker or throttle failures.
- `retry`: `BudgetConfig.DisableFloorRefill` and `BudgetConfig.DisableSuccessRefill`.
- `throttle`: `(*Adaptive).Unrecord` to avoid counting locally aborted requests as backend rejections.
- `laravel`: `MaxReplayBodyBytes` and `StatusClassifier` fields on `ClientProfile`.

### Changed
- `core`: narrowed `Clock` interface to `Now() time.Time`.
- `breaker`: widened `Counts` and threshold config fields from `uint32` to `uint64`; evaluated `FailureRatio` against completed requests; made `State`, `Counts`, and `Snapshot` strictly read-only; treated custom `IsFailure(err) == false` results as benign successes; clarified tumbling `Window` semantics.
- `httpx`: placed `Bulkhead` outside `CircuitBreaker` so `ErrBulkheadFull` never trips breakers; kept `TotalTimeout` and `PerAttemptTimeout` contexts alive until `resp.Body.Close()`.
- `timeout`: adopted `context.WithTimeoutCause(..., core.ErrTimeout)` and returned `core.ErrTimeout` immediately for negative durations.
- `laravel`: checked `Breaker` before `Bulkhead` in `Protect`; returned shallow `*http.Client` copies from `Client(name)`; mapped bulkhead wait `context.DeadlineExceeded` to HTTP `504`; used `breaker.Snapshot()` in `resilience:status`; preserved explicit registry entries on key collisions.

### Fixed
- `httpx`: stopped mutating caller `req.Body`; preserved `http.NoBody`; closed `req.Body` on early rejections and when superseded by `GetBody`; guarded `math.MaxInt64` overflow in body buffering; treated empty `req.Method` as `GET`; prevented integer overflow in `parseRetryAfter`; wrapped breaker `done` in a panic-safe `defer`; skipped throttle rejection recording on `context.Canceled` and `ErrBulkheadFull`.
- `retry`: retried `core.ErrTimeout` before rejecting `context.DeadlineExceeded`; checked remaining `ctx.Deadline()` before consuming budget, calling `OnRetry`, or sleeping; validated `JitterStrategy`; guarded `NaN`/`Inf` RNG and config floats; rejected `0 < MaxTokens < 1.0` in `NewBudget`; avoided wrapping `ErrRetriesExhausted` when `MaxAttempts == 1`.
- `breaker`: recorded recovered panics unconditionally as failures regardless of custom `IsFailure`; rejected `NaN`/`Inf` `FailureRatio`.
- `hedge`: recovered and re-panicked goroutine panics on the caller goroutine; guarded `MaxHedges` overflow; drained losing goroutine results when a discard callback is supplied.
- `throttle`: kept window advance step count as `int64` before clamping; rejected `Window / Buckets <= 0` and `NaN`/`Inf` `K`; invoked `RandFloat64()` outside the mutex; checked `ctx.Err()` before `Allow()` and avoided recording `context.Canceled` as a rejection.
- `laravel`: wrapped breaker `done` in a panic-safe `defer` in `Protect`; guarded nil receiver and `Register(nil)`.

### Initial Pre-Release
- `core`: sentinel errors, `Permanent` error wrapper, `RetryAfterError`, `Clock`, and leak-safe `SleepContext`.
- `breaker`: thread-safe circuit breaker (`Closed`, `Open`, `Half-Open`).
- `bulkhead`: semaphore concurrency isolator with optional `MaxWait` and idempotent slot release.
- `retry`: exponential backoff with Full/Equal/No jitter, `Retry-After` overrides, permanent short-circuiting, and token-bucket `Budget`.
- `throttle`: Google SRE client-side adaptive throttling with sliding ring-buffer window.
- `timeout`: deadline-tightening `WithBudget` helper and local `ErrTimeout` execution wrappers.
- `hedge`: tail-latency hedged request execution with automatic cancellation and optional budget gating.
- `httpx`: composable `net/http.RoundTripper` and `*http.Client` with body replay safety and keep-alive draining.
- `laravel`: isolated `go.laravel.com v0.7.0` adapter with named HTTP clients, `Protect` middleware, and `resilience:status` CLI command.
