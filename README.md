# Goravel Workflows

Replayable Go workflows for Goravel 1.18 with PostgreSQL and native asynchronous queue drivers. The worker receives a run ID. PostgreSQL owns the input, outcome, step journal, timers and pending deliveries.

## Setup

1. Install `github.com/freshost/goravel-workflows` with Go 1.26. Register `&workflows.ServiceProvider{}` after the Goravel ORM and queue providers.
2. Configure PostgreSQL as the default database. Provision the native queue driver and its tables or stream and durable consumer. The package inherits `queue.default` and the selected connection's queue name. Override only what differs.
3. Run `go run . artisan workflows:migrate` in your migration environment. An application can opt into schema creation on first resolution with `workflows.auto_migrate`.
4. Register versioned definitions before starting workers. Run `artisan workflows:dispatch` and a native Goravel consumer for each queue. The dispatcher can run in multiple processes.

Example configuration for an existing NATS connection:

```go
config.Add("workflows", map[string]any{
    "connection": "nats",
    "queue":      "approvals",
    "limit":      4,
})
```

## Example

```go
var review = workflows.Definition[string, bool]{Name: "review.v1"}

func register(e *workflows.Engine) error {
    return review.Register(e, func(c *workflows.Context, input string) (bool, error) {
        return workflows.WaitForSignal[bool](c, "approval", "answer", 24*time.Hour)
    })
}
```

Resolve the engine with `facades.Workflow(app)` from the package's `facades` subpackage. A producer calls `review.Start(ctx, e, input, workflows.Options{ID: id})` or `review.EnqueueInTransaction(e, tx, input, options)` inside an active Goravel transaction. An authorized caller sends `e.Signal(ctx, id, "answer", responseID, true)`. Retrieve the result with `workflows.Lookup[bool](e, id).Result(ctx)`.

See [execution and recovery](docs/execution.md) for retries, ordering, child workflows, scheduling, and operating limits. Development status is pre-release. The MIT license applies.
