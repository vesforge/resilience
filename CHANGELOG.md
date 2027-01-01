# Changelog

All notable changes to `vesforge/resilience` are documented in this file.

## [Unreleased]

## [0.1.0] - 2027-01-01

### Added
- `breaker`: atomic read-only `Snapshot() (State, Counts)` and `Ignore(err)` for neutral breaker accounting independent of custom `IsFailure` predicates.
- `bulkhead`: non-blocking `TryAcquire() (func(), bool)` and nil-receiver safety on `Execute`.
- `hedge`: `DoWithDiscard` for releasing winning-race losing values and `(*Hedger).Execute`.
- `httpx`: `OutcomeRetryableAccept` for retrying responses (such as per-tenant HTTP 429) without recording circuit breaker or throttle failures.
- `retry`: `BudgetConfig.DisableFloorRefill` and `BudgetConfig.DisableSuccessRefill`.
- `throttle`: `(*Adaptive).Unrecord` to avoid counting locally aborted requests as backend rejections.
- `laravel`: `MaxReplayBodyBytes`, `DisableReplayBuffering`, and `StatusClassifier` fields on `ClientProfile`.

### Changed
- `httpx`: Deferred request-body buffering into attempt 1 after bulkhead and circuit-breaker admission; read bodies in 32 KiB chunks and skipped buffering when `ContentLength > MaxReplayBodyBytes`; defined `WithMaxReplayBodyBytes(0)` as stream-once without retries; used `GetBody` only for retry attempts (`> 1`); memoized status classification to once per response; skipped `drainAndClose` drain for HTTP/2 and responses over 64 KiB with a 100 ms drain bound.
- `core`: narrowed `Clock` interface to `Now() time.Time`.
- `breaker`: widened `Counts` and threshold config fields from `uint32` to `uint64`; evaluated `FailureRatio` against completed requests; made `State`, `Counts`, and `Snapshot` strictly read-only; treated custom `IsFailure(err) == false` results as benign successes; clarified tumbling `Window` semantics.
- `httpx`: placed `Bulkhead` outside `CircuitBreaker` so `ErrBulkheadFull` never trips breakers; kept `TotalTimeout` and `PerAttemptTimeout` contexts alive until `resp.Body.Close()`.
- `timeout`: adopted `context.WithTimeoutCause(..., core.ErrTimeout)` and returned `core.ErrTimeout` immediately for negative durations.
- `laravel`: checked `Breaker` before `Bulkhead` in `Protect`; returned shallow `*http.Client` copies from `Client(name)`; mapped bulkhead wait `context.DeadlineExceeded` to HTTP `504`; used `breaker.Snapshot()` in `resilience:status`; preserved explicit registry entries on key collisions.

### Fixed
- `httpx`: Stopped retrying oversized unknown-length streamed bodies immediately after attempt 1 (returning the upstream response without burning retry budget, invoking `OnRetry`, or sleeping); derived `PerAttemptTimeout` before lazy body buffering; made `drainAndClose` context-aware with fast-paths for empty bodies and bounded chunked reads; closed caller `req.Body` if `ctx` cancels before attempt 1; closed `resp.Body` on classifier/callback panics and dropped `*http.Response` retention from `statusError`.
- `breaker`, `bulkhead`, `retry`, `throttle`, `laravel`: Used `breaker.Ignore` for pre-backend body errors (`httpx`) and client disconnects (`laravel.Protect`); aligned nil-receiver safety across `breaker`, `bulkhead`, `retry`, and `throttle`; capped default `retry.BaseDelay` to explicit smaller `MaxDelay`.
- `breaker`: Fixed `halfOpenInFlight` leak on `runtime.Goexit` and added tumbling window rollover in `afterRequest`.
- `hedge`: Capped results channel allocation to avoid `makechan` panics on huge `MaxHedges`.
- `retry`, `httpx`, `laravel`: Wrapped `lastErr` in `ErrDelayExceedsDeadline`, failed fast on negative `PerAttemptTimeout`, checked `context.Canceled` before HTTP 5xx in `Protect`, and derived timeout contexts before `Bulkhead.Acquire`.
- `breaker`, `laravel`: Added `breaker.ForceFailure` and applied it in `httpx` (5xx) and `laravel.Protect` (5xx and 504 timeout) so allowlist `IsFailure` predicates cannot mask server errors or timeouts; made `halfOpenInFlight` release panic-safe across `OnStateChange` and `IsFailure`.
- `retry`: Enforced `core.IsPermanent` unconditionally before custom `RetryIf`, added `WithBeforeSleep` (cleared in nested `retry.Do` contexts), returned a distinct wrapped `context.DeadlineExceeded` when retry delay exceeds remaining deadline, and read `Clock.Now()` before locking with `defer b.mu.Unlock()` in `Budget`.
- `httpx`: Checked `StateOpen` before buffering bodies, drained/closed retryable response bodies before backoff sleep, reset `lastStatusOutcome` per attempt, unrecorded local pre-backend errors (`!backendAttempted`) and `OutcomeRetryableAccept` timeouts from adaptive throttling, stopped crediting `Budget` on `OutcomeFailure`, preserved `core.ErrTimeout` when retry backoff exceeds `TotalTimeout`, and handled `bufferRequestBody` panics safely across goroutines.
- `throttle`, `hedge`: Added `bucketSeq`, `AllowToken`, and `UnrecordToken` for accurate window-rotation unrecording; recovered `discard` panics, ordered `OnHedge` before counter bump, and reset timer ticks after transient budget exhaustion in `hedge`.
- CI: Migrated `.golangci.yml` to v2 schema, upgraded CI to `golangci-lint-action@v9` (`v2.13.2`), pinned GitHub Actions to commit SHAs and `govulncheck@v1.11.0`, and added `-count=1` to `-race` test steps.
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
