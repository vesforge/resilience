# Repository Guidelines

## Structure & Modules

- Root module `github.com/vesforge/resilience` (`go 1.23`) MUST remain zero external dependencies (Go standard library only).
- `laravel/` is an isolated sub-module (`github.com/vesforge/resilience/laravel`, `go 1.27`, `go.laravel.com v0.7.0`) using a local `replace` directive pre-release.

## Commands

Run from repository root:

```bash
go vet ./...
go test -race -v -count=1 ./...
golangci-lint run
```

Run from `laravel/`:

```bash
go vet ./...
go test -race -v -count=1 ./...
```

## Conventions

- Every exported symbol requires a doc comment starting with its identifier.
- Keep callbacks (`OnStateChange`, `OnDrop`, `OnReject`, `OnRetry`, `OnHedge`) outside mutexes to avoid deadlocks.
- Always stop timers (`time.NewTimer`) and cancel derived contexts before returning.
- Do not add release workflows or git tags until explicitly planned.
