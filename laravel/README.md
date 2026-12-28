# vesforge/resilience/laravel

Thin [Laravel Go](https://go.laravel.com) (`v0.7.0`, Go 1.27+) adapter sub-module for `vesforge/resilience`.

## Install

```bash
go get github.com/vesforge/resilience/laravel
```

## Features

- `Package`: registers named resilient `*http.Client` profiles (including `MaxReplayBodyBytes` and `StatusClassifier`), returns shallow client copies from `Client(name)`, preserves explicit `Breakers`/`Bulkheads`/`Throttles` entries on key collisions, and exposes registered components.
- `Protect`: HTTP middleware enforcing optional `Breaker` (`503`, panic-safe), `Bulkhead` (`503` + `Retry-After: 1`, or `504` on wait deadline expiration), and `Timeout` (`504`).
- `resilience:status`: CLI command displaying atomic point-in-time breaker snapshots, bulkhead saturation, and adaptive throttle drop probability.

## Usage

```go
cb, _ := breaker.New(breaker.Config{Name: "payments", FailureThreshold: 5})
bh, _ := bulkhead.New(bulkhead.Config{Name: "payments", MaxConcurrent: 16})

resiliencePkg := resilience.New(resilience.Config{
    Clients: map[string]resilience.ClientProfile{
        "payments": {
            Breaker:           cb,
            Bulkhead:          bh,
            PerAttemptTimeout: 2 * time.Second,
            TotalTimeout:      5 * time.Second,
        },
    },
})

app, err := laravel.New(laravel.Options{
    Packages: []laravel.Package{resiliencePkg},
})
```

Register `resilience.Protect{Breaker: cb, Bulkhead: bh, Timeout: 3 * time.Second}` as route middleware, and inspect live health with:

```bash
go run . resilience:status
```
