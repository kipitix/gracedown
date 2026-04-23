# gracedown

Graceful shutdown manager for layered Go applications.

Supports two registration levels: interface layer and infrastructure layer.

[More on Clean Architecture and DDD.](https://github.com/sesigl/go-project-ddd-template)

Shutdown is triggered upon receiving an [OS signal](https://en.wikipedia.org/wiki/Signal_(IPC)).

## Installation

```bash
go get github.com/kipitix/gracedown
```

## Usage

```go
manager := gracedown.NewManager(
    gracedown.WithGlobalTimeout(45 * time.Second),
)

// Infrastructure layer (stopped last)
manager.RegisterInfrastructure("PostgreSQL", 10*time.Second, db.Close)
manager.RegisterInfrastructure("Redis", 5*time.Second, redis.Close)

// Interface layer (stopped first)
manager.RegisterInterface("HTTP Server", 15*time.Second, server.Shutdown)

// Blocks until SIGINT/SIGTERM, then shuts down gracefully.
// The caller decides the exit code.
if err := manager.WaitForSignalAndShutdown(); err != nil {
    fmt.Fprintf(os.Stderr, "shutdown error: %v\n", err)
    os.Exit(gracedown.ExitFailure)
}
```

## Emergency shutdown

Use `EmergencyShutdown` to gracefully stop all components when an unrecoverable error occurs during startup or runtime:

```go
if err := db.Connect(ctx); err != nil {
    fmt.Fprintf(os.Stderr, "db failed: %v\n", err)
    if shutdownErr := manager.EmergencyShutdown(); shutdownErr != nil {
        fmt.Fprintf(os.Stderr, "emergency shutdown error: %v\n", shutdownErr)
    }
    os.Exit(gracedown.ExitUnavailable)
}
```

## Exit codes

The package exposes standard exit codes from `sysexits.h` for use in your application:

```go
gracedown.ExitSuccess     // 0
gracedown.ExitFailure     // 1
gracedown.ExitUnavailable // 69 — service unavailable
gracedown.ExitIOErr       // 74 — I/O error
// … and more (ExitUsage, ExitConfig, ExitNoPerm, etc.)
```
