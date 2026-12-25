# Goravel Workflows

Replayable Go workflows for Goravel 1.18 with PostgreSQL and native asynchronous queue drivers. The worker receives a run ID. PostgreSQL owns the input, outcome, step journal, timers and pending deliveries.

## Structure

- The root package defines workflows, steps, waits, queue workers and the Goravel service provider.
- [contracts](contracts) defines the store and lease interfaces shared by drivers.
- [drivers/postgres](drivers/postgres) implements persistence and embeds its [migrations](drivers/postgres/migrations).
- [commands](commands), [facades](facades) and [setup](setup) provide Artisan commands, engine resolution and installation.

## Setup

In a Goravel 1.18 application with Go 1.26 and the standard bootstrap layout, run:

```sh
./artisan package:install github.com/freshost/goravel-workflows
```

The [installer](setup/setup.go) registers the provider and adds [config/workflows.go](setup/config/workflows.go). For a manual installation, add the module, import it as `workflows` and register `&workflows.ServiceProvider{}` after the ORM and queue providers. Publish the optional configuration with `./artisan vendor:publish --package=github.com/freshost/goravel-workflows`.

1. Register the PostgreSQL and queue drivers.
2. Configure PostgreSQL as the default database. Provision the native queue driver and its tables or stream and durable consumer. The package inherits `queue.default` and the selected connection's queue name. Override only what differs.
3. Run `./artisan workflows:migrate` in your migration environment. An application can opt into schema creation on first resolution with `workflows.auto_migrate`.
4. Register versioned definitions before starting workers. Run `./artisan workflows:dispatch` and a native Goravel consumer for each queue. The dispatcher can run in multiple processes.

Example configuration for an existing NATS connection:

```dotenv
WORKFLOW_QUEUE_CONNECTION=nats
WORKFLOW_QUEUE=approvals
WORKFLOW_CONCURRENCY=4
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

Resolve the engine with `facades.Workflow()` from the package's `facades` subpackage or `workflows.Resolve(app)` in a provider. A producer calls `review.Start(ctx, e, input, workflows.Options{ID: id})` or `review.EnqueueInTransaction(e, tx, input, options)` inside an active Goravel transaction. An authorized caller sends `e.Signal(ctx, id, "answer", responseID, true)`. Retrieve the result with `workflows.Lookup[bool](e, id).Result(ctx)`.

See [execution and recovery](docs/execution.md) for retries, ordering, child workflows, scheduling, and operating limits. Development status is pre-release. The MIT license applies.
