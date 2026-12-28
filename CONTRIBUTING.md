# Contributing to vesforge/resilience

Thank you for contributing!

## Guidelines

1. Keep the root module (`github.com/vesforge/resilience`) at **zero external dependencies** (Go standard library only).
2. Add framework integrations only under isolated sub-modules (such as `laravel/`).
3. Include deterministic unit tests (use `core.Clock` and injectable RNG functions rather than flaky sleeps where possible).
4. Ensure all checks pass before opening a pull request:
   - `gofmt -l .`
   - `go vet ./...`
   - `go test -race -v ./...`
   - `golangci-lint run`
   - `(cd laravel && go vet ./... && go test -race -v ./...)`
