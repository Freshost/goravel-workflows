# Goravel Workflows

Replayable Go workflows for Goravel 1.18 with PostgreSQL and native asynchronous queue drivers. The worker receives a run ID. PostgreSQL owns the input, outcome, step journal, timers and pending deliveries.

## Structure

- [workflow.go](workflow.go) and [service_provider.go](service_provider.go) create and register the engine.
- [services/workflow](services/workflow) runs definitions, steps, waits, scheduled dispatch and queue workers.
- [models](models) defines run requests and schedules. [contracts](contracts) defines the store and lease interfaces.
- [drivers/postgres](drivers/postgres) implements persistence using the [migrations](migrations).
- [commands](commands), [facades](facades), [config](config) and [setup](setup) integrate with Goravel.

## Setup

In a Goravel 1.18 application with Go 1.26 and the standard bootstrap layout, run:

```sh
./artisan package:install github.com/freshost/goravel-workflows
```

The [installer](setup/setup.go) registers the provider and adds [config/workflows.go](config/workflows.go). For a manual installation, add the module, import it as `workflows` and register `&workflows.ServiceProvider{}` after the ORM and queue providers. Publish the optional configuration with `./artisan vendor:publish --package=github.com/freshost/goravel-workflows`.

1. Register the PostgreSQL and queue drivers.
2. Configure PostgreSQL as the default database. Provision the native queue driver and its tables or stream and durable consumer. The package inherits `queue.default` and the selected connection's queue name. Override only what differs.
3. Run `./artisan workflows:migrate` in your migration environment. An application can opt into schema creation on first resolution with `workflows.auto_migrate`.
4. Register [compatible definitions](docs/execution.md#definition-compatibility) before starting workers. Run `./artisan workflows:dispatch` and a native Goravel consumer for each queue. The dispatcher can run in multiple processes.

Example configuration for an existing NATS connection:

```dotenv
WORKFLOW_QUEUE_CONNECTION=nats
WORKFLOW_QUEUE=approvals
WORKFLOW_CONCURRENCY=4
```

## Imports

Keep the root import for provider registration. Import `services/workflow` for execution, `models` for `Options`, `Request`, `Schedule` and `Tick`, and `contracts` for `ErrConflict` and `ErrLostLease`. Use `postgres.New(app.MakeOrm(), queue)` from `drivers/postgres` for direct store access. Both `postgres.New` and `workflow.New` accept a Goravel ORM instance.

## Example

Run `./artisan make:workflow ReviewDocument` to create `app/workflows/review_document_workflow.go`. Implement the handler and call `RegisterReviewDocument(e)` before starting the worker. See [testing and worker events](docs/execution.md#testing-and-worker-events).

```go
import (
    "time"

    "github.com/freshost/goravel-workflows/services/workflow"
)

var review = workflow.Definition[string, bool]{Name: "review.v1"}

func register(e *workflow.Engine) error {
    return review.Register(e, func(c *workflow.Context, input string) (bool, error) {
        return workflow.WaitForSignal[bool](c, "approval", "answer", 24*time.Hour)
    })
}
```

Resolve the engine with `facades.Workflow()` from the package's `facades` subpackage or `workflows.Resolve(app)` in a provider. A producer calls `review.Start(ctx, e, input, models.Options{ID: id})` or `review.EnqueueInTransaction(e, tx, input, options)` inside an active Goravel transaction. An authorized caller sends `e.Signal(ctx, id, "answer", responseID, true)`. Retrieve the result with `workflow.Lookup[bool](e, id).Result(ctx)`.

The [approval worker](examples/approval/approval.go) connects the producer, signal and worker. Run `approval.Serve(ctx, app, publish)` in a dedicated Goravel process with a shutdown context and an idempotent publisher. In your authorized HTTP handlers use the resolved engine with `approval.Start` and `approval.Answer`. Keep the dispatcher running separately.

## Operations

Run `./artisan workflows:status` for queue statistics and `./artisan workflows:health` for storage and job registration checks. Use `workflows:list` and `workflows:show` to inspect runs. Use `workflows:pause` and `workflows:resume` to control claims. Read [execution and recovery](docs/execution.md) before retrying, cancelling or compacting history. See [storage drivers and DBOS migration](docs/storage.md) for backend requirements.

Licensed under MIT.
