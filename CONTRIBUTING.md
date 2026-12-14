# Contributing to Gantry

Reproducible bug reports, documentation fixes, and code changes are welcome.
For a change to the public API, job delivery, or Redis storage, open an
[issue](https://github.com/haonox/gantry/issues) first so we can discuss the
use case and compatibility implications.

## Run the tests

Use Go 1.26 or newer and put Redis 7 or newer on your PATH as `redis-server`.
The integration tests start disposable Redis processes with temporary
directories, Unix sockets, and loopback ports. They ignore `REDIS_ADDR`.
If the binary is missing, integration tests may be skipped.

```sh
redis-server --version
go mod tidy -diff
go vet ./...
go test -race -count=1 ./...
```

For changes to the worker lifecycle, run the longer resource test.

```sh
GANTRY_STRESS_WAVES=40 go test -race -count=1 -run '^TestWorkerResourceBounds$' .
```

## Submit a change

- Format changed Go files with `gofmt`. Keep the pull request focused and explain the observable behavior.
- Add a regression test for a bug. For Redis state transitions, cover duplicate requests, stale owners, and a committed write whose response was lost.
- Document public behavior in Go comments. Keep [English](README.md) and [Chinese](README.zh-CN.md) examples in sync.
- Use a descriptive commit subject such as `fix: reject stale replay requests`.

For bug reports, include Go and Redis versions, a minimal reproducer, the
expected outcome, and the observed outcome. Remove credentials, customer data,
job payloads, and private endpoints from logs before sharing them.
