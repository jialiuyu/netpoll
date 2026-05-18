# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Test Commands

```bash
# Build all packages
go build ./...

# Run all tests with race detector
go test -timeout=2m -race ./...

# Run a single test
go test -timeout=2m -race -run TestName ./...

# Run benchmarks
go test -bench=. -benchmem -run=none ./... -benchtime=100ms

# Lint (uses .golangci.yaml config)
golangci-lint run
```

## Architecture

Netpoll is a high-performance non-blocking I/O networking framework for Go, using epoll (Linux) and kqueue (macOS/BSD). It is a single Go module (`github.com/cloudwego/netpoll`) with no internal sub-modules.

### Core Interfaces (root package)

- **`Connection`** (`connection.go`) — central abstraction extending `net.Conn` with zero-copy `Reader()`/`Writer()`, timeout control, and `OnRequest` handler registration
- **`Reader` / `Writer`** (`nocopy.go`) — zero-copy I/O using linked-buffer nodes (`LinkBuffer`)
- **`Poll`** (`poll.go`) — OS-level event polling abstraction (epoll/kqueue)
- **`EventLoop`** (`eventloop.go`) — server-side event loop with `Serve(Listener)` / `Shutdown(ctx)`
- **`Dialer`** (`connection.go`) — client-side connection factory

### Connection Lifecycle

```
OnPrepare → OnConnect → [OnRequest (repeated, serialized)] → OnDisconnect → CloseCallbacks
```

### Key Implementation Files

| File | Role |
|------|------|
| `connection_impl.go` | `connection` struct — composes netFD, callbacks, LinkBuffers, state machine |
| `connection_lock.go` | Lock-free state machine using atomic CAS (`processing` → `flushing` → `closing`) |
| `nocopy_linkbuffer.go` | `LinkBuffer` — linked-list zero-copy buffer with `sync.Pool` node reuse |
| `fd_operator.go` | `FDOperator` — bridges FD with poll events, CAS state machine |
| `poll_manager.go` | `manager` — pool of `Poll` instances with round-robin/random load balancing |
| `netpoll_unix.go` | `eventLoop` implementation (Linux/macOS) |
| `netpoll_server.go` | `server` — accepts connections from listener FD |

### Platform-Specific Code

Build tags separate implementations:
- `*_linux.go` — epoll-based poll, `sendmsg`, socket options
- `*_bsd.go` — kqueue-based poll, `sendmsg`, socket options
- `*_windows.go` — stubs (not supported)
- `*_race.go` / `*_norace.go` — race-detector-optimized variants

### Sub-packages

- **`mux`** (`mux/shard_queue.go`) — sharded lock-free write queue for multiplexed connections
- **`internal/runner** (`internal/runner/runner.go`) — pluggable goroutine pool for callbacks (defaults to bytedance/gopool)

### Dependencies

- `github.com/bytedance/gopkg` — memory cache (`mcache`), goroutine pool, fast random
- `github.com/cloudwego/gopkg` — alternative goroutine pool (opt-in via `USE_CLOUDWEGO_GOPOOL=1`)
- `golang.org/x/sys` — unix epoll/kqueue syscalls

## Conventions

- Commit messages follow [AngularJS Git Commit Message Conventions](https://docs.google.com/document/d/1QrDFcIiPjSLDn3EL15IJygNPiHORgU1_OOAqWjiDU5Y/edit)
- Branching uses git-flow: develop from `develop`, PR to `main`
- License headers required (Apache 2.0, checked by `skywalking-eyes`)
- Go 1.20 minimum compatibility
- Linters: `gofumpt` (with extra rules), `goimports` (local prefix: `github.com/cloudwego/netpoll`), `staticcheck`, `gosimple`, `govet`, `unused`, `unconvert`, `ineffassign`
