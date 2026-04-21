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

// Blocks until SIGINT/SIGTERM, then shuts down and calls os.Exit
manager.WaitForSignalAndShutdown()
```

## Emergency shutdown

Use `EmergencyShutdown` to gracefully stop all components when an unrecoverable error occurs during startup or runtime:

```go
if err := db.Connect(ctx); err != nil {
    manager.EmergencyShutdown(err, gracedown.ExitUnavailable)
}
```
