# vesforge/resilience/laravel

Thin [Laravel Go](https://go.laravel.com) (`v0.7.0`) adapter sub-module for `vesforge/resilience`.

## Features

- `Package`: registers named resilient `*http.Client` profiles and exposes registered circuit breakers, bulkheads, and adaptive throttlers.
- `Protect`: HTTP middleware enforcing optional `Bulkhead` (`503` + `Retry-After: 1`), `Breaker` (`503`), and `Timeout` (`504`).
- `resilience:status`: CLI command displaying live breaker states/counts, bulkhead saturation, and adaptive throttle drop probability.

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
