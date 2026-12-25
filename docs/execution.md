# Execution and recovery

## Ownership

Use one database or isolated schema per application. Treat run IDs as unique across that schema, even across queues. Authorize every caller and scope IDs, partition keys and signal keys before handing them to the engine. Queue names identify a single delivery connection within a schema. Keep the queue, concurrency limit and registered versions consistent across workers. An omitted or zero limit permits unlimited active claims. Worker parallelism still follows Goravel configuration.

Use one engine per queue. With the service provider, resolve the singleton during boot before consuming jobs. For additional queues call `workflow.New(app.MakeOrm(), app.MakeQueue(), connection, queueName)` with the application ORM. Run `e.RunDispatcher(ctx)` for that queue and obtain its native consumer from `worker := e.Worker()`. Call `worker.Run()` in the worker process and `worker.Shutdown()` once on shutdown. Bind the execution context with `e.WithContext(ctx)` before starting if the host owns shutdown. Avoid starting another consumer of that queue without the same job registry.

## Definition compatibility

A definition name is the durable lookup key. The `.v1` suffix in examples is optional. Reuse the name for compatible code changes. If a change would reinterpret saved input or checkpoints, register a new name and keep the previous handler available until its runs finish. There is no automatic build hash or routing to a particular worker version.

When a worker lacks a handler, it releases the claim, emits a waiting event and defers the run for one minute. PostgreSQL reports `definition_unavailable` in `workflows:show` until the next claim. Deploy the missing handler on all workers of that queue. Waiting preserves the partition and does not spend the handler retry budget. Custom stores can persist the same diagnostic with `contracts.DefinitionWaiter`.

## Transactions and recovery

Use a stable operation ID for each logical run. Submitting the same input, name, queue, priority, partition and parent under the same ID is idempotent. A mismatch returns `contracts.ErrConflict`. For a business write, call `EnqueueInTransaction` in the same PostgreSQL database and schema and propagate any error to roll back. Returning from the call does not imply a commit. A separate connection cannot observe the pending dispatch until commit.

`RunDispatcher` checks once at startup and registers a Goravel Task Scheduling callback with `EverySecond().SkipIfStillRunning()`. Each dispatcher owns its scheduler. With PostgreSQL, a dispatch cycle publishes up to eight batches of 64 wake-ups. A partial batch or a publication error stops further reservations for that cycle. Cancelling its context stops it on the next tick after any active dispatch returns. No additional `schedule:run` process is required. PostgreSQL coordinates delivery across processes and stores dynamic schedules.

An eligible row doubles as the outbox. The dispatcher reserves a 30-second publication window, then publishes outside the transaction. An unclaimed run becomes eligible again. An executing worker renews its 30-second lease every ten seconds. An expired or superseded worker cannot save a checkpoint. PostgreSQL remains authoritative on failed acknowledgements. Goravel's database queue may retain abandoned reservations after process death. Monitor queue storage separately.

An empty partition permits independent runs. In each nonempty partition, the lowest numeric priority wins among queued runs, with sequence as the tie-breaker. An active or waiting owner keeps its partition ahead of manual retries, including bulk retries. PostgreSQL rejects a child whose nonempty partition matches any ancestor. Avoid circular waits across independent trees. Serialize related producers if concurrent uncommitted changes must have a defined order.

## Replay rules

Handlers re-enter from the beginning. Keep control flow deterministic and give each step, timer, join and signal wait a stable unique key. Register a new versioned name for incompatible changes. Keep old handlers until their runs finish. Never share a workflow context across goroutines or intercept the engine's internal suspension panic. Deferred code executes on suspension too.

```go
receipt, err := workflow.Step(c, "apply", workflow.Retry{
    MaxRetries: 7,
    Base: time.Second,
    Max: time.Minute,
    Retryable: isTransient,
}, func(ctx context.Context) (Receipt, error) {
    return apply(ctx, c.ID+"/apply")
})
```

A retry budget of seven allows eight observed attempts. A crash before a checkpoint can repeat an external action. Pass a stable idempotency key and honor context cancellation. Store sanitized JSON results, including any failure details needed by a handler. The engine returns `ErrFailed` on a terminal step failure. A handler may persist a business failure and return a normal result. For errors recognized by `workflow.IsTransient`, the handler has five automatic retries per run, five seconds apart. Each step using `Retry{}` gets the same independent budget. Positive `MaxRetries` or an explicit `Retryable` predicate selects the step policy instead. Use a predicate and zero retries to disable automatic step retries. Counters survive worker restarts. Explicit `RecheckAfter` waits use the application's deadline. Other unhandled errors and handler panics fail the run.

Use `Sleep(c, key, duration)` and `WaitForSignal[T](c, key, topic, timeout)` to release the worker. A nonpositive signal timeout waits indefinitely. Signals are deduplicated by run and signal key and consumed in order per topic. Start parallel children with `definition.Child(c, input, options)` before calling each handle's `Await(c, key, timeout)`. Use a unique child ID per parent and step. PostgreSQL makes the parent eligible at its deadline or when the awaited child finishes, fails or is cancelled. A missing child or a child belonging to another parent ends the run with `child_not_found`. PostgreSQL compares the child's finish time with the saved deadline. A late result returns `context.DeadlineExceeded` even if both events happened before the parent resumed. Custom stores can implement `contracts.TimedReader` for the same behavior. Without it, a terminal result visible on resume takes precedence. `e.Cancel(ctx, id, true)` also cancels descendants. A cancellation fences writes immediately. In-flight code observes cancellation on lease refresh and external actions already accepted cannot be undone.

## Scheduling and retention

Use `Schedule`, `Schedules(ctx, prefix)` and `Unschedule` on the target engine. A schedule uses a five- or six-field cron expression and IANA zone. The versioned handler accepts `models.Tick[T]` containing the schedule name, UTC scheduled time and typed input. Missed intervals are coalesced and ticks older than the current minute are skipped. An invalid schedule is deferred for a minute and logged without blocking other ticks or ordinary deliveries. The original due time remains subject to the missed-tick policy. Keep hosts synchronized.

Automatic compaction is disabled by default. Set `WORKFLOW_RETENTION_DAYS` to a positive number (up to 36500) in the published config or set `e.RetentionDays` before starting the dispatcher. At startup and hourly, each dispatcher compacts up to eight batches of 500 histories with a single retention cutoff per cycle. A partial batch ends the cycle. Older installations must add the new `retention_days` setting to their published configuration.

The journal is stored as JSONB on each run. Keep inputs and results small and store large objects externally. Protect and back up the database, including recorded signals. No external side effect has an exactly-once guarantee.

## Goravel integration

The package follows [Goravel package development](https://www.goravel.dev/digging-deeper/package-development.html). The root provider owns the singleton, publishes the configuration and registers the Artisan commands. The facade uses the registered application. Prefer explicit resolution in application providers. The installer targets the Goravel 1.18 bootstrap layout. Uninstallation keeps customized configuration and all persisted data.

The driver uses Goravel ORM for queries, locks and transactions. PostgreSQL-specific statements through `Raw` and `Exec` handle atomic claims, skip-locked batches, conditional inserts and schema creation. Use the same PostgreSQL connection for domain writes and workflow admission.

The PostgreSQL implementation satisfies the [Store and Lease contracts](../contracts/store.go). Supply a custom implementation with `workflow.NewWithStore`. Store drivers must compare identity and input on duplicate creation, fail closed on unsupported caller transactions, and return `sql.ErrNoRows` for ineligible claims and absent signals. A lease is valid only for the claimed generation. The journal is an opaque JSON document. The signal cursor is the last consumed sequence for that topic. Queue drivers use the normal Goravel driver contract independently of storage.

For a long-running external job, checkpoint admission in a step and inspect the external state on each handler invocation. Return `workflow.RecheckAfter(delay)` from the handler while the job is pending. This releases the worker and schedules a fresh observation without appending an entry for each poll. Keep a durable deadline in the application and return a terminal outcome when it expires.

## Administration

Commands use the configured queue. Restrict command access to authorized operators. List and show return metadata without input, result or signal bodies.

```sh
./artisan workflows:status
./artisan workflows:health
./artisan workflows:list --limit=25
./artisan workflows:show --id=review-42
./artisan workflows:retry --id=review-42
./artisan workflows:cancel --id=review-43
./artisan workflows:prune --days=30
```

`status` reports the connection, driver, store, queue, ready/running/waiting/failed counts, expired leases and oldest overdue ready or waiting age in seconds. Expired leases are included in running. Sleeping timers are excluded from pending age. `health` returns an error on storage query failure, unresolved queue or job registration, or expired leases. For a live connection check, implement `contracts.BrokerHealth.CheckQueue(ctx, queue)` on the queue driver or set `e.BrokerHealth` during boot. The callback takes precedence and must respect the five-second context deadline. Probes should inspect the configured queue without consuming or publishing a job. Health reports an unavailable probe explicitly. A successful check alone cannot prove end-to-end delivery. Applications can call `e.Snapshot(ctx)` directly.

`FailureCode` distinguishes handler errors, failed steps, exhausted transient retries, timeouts, cancelled dependencies, panics and output encoding errors. Check the step's `Failure` and `Attempts` for a failed step. Exception text and panic values are never included in these categories. Earlier runs can have an empty code.

### Queue control

```sh
./artisan workflows:pause
./artisan workflows:retry --all --workflow=review.v1
./artisan workflows:resume
```

Pause blocks new claims across processes for this queue, including jobs already in the broker. Running handlers continue to their next suspension or completion. Producers and schedules still admit work. Check `Paused` with `workflows:status`. After resume, existing publication reservations may take up to 30 seconds to expire.

Bulk retry applies the same eligibility rules as a single retry. The workflow filter is an exact versioned definition name. Omitting it retries every eligible failed root in the configured queue. An empty explicit filter is rejected. Review idempotency before running either command.

Before invoking the handler, the engine checks the journal for malformed records. Incompatible input, signal, step, child output or journal data ends the run with a category such as `signal_decoding`. JSON null is rejected for scalar destinations without a custom decoder. Outside a handler, `Handle.Result` returns the decoding error to its caller. Use a pointer when null is a valid response. A checkpoint or output that cannot be encoded or stored as JSONB ends the run with `checkpoint_encoding` or `result_encoding`. Examples include embedded NUL characters and numbers outside the PostgreSQL numeric range. The last successful checkpoint remains available.

Both retry commands exclude encoding and decoding failures, failed child joins and timed-out waits. Reconcile those external effects before deliberately submitting a new run with a new ID. Retry accepts a failed root and reuses its ID, successful checkpoints, timers and consumed signals. It clears failed step entries, the handler retry counter and the failure code. Check external effects first. Retry cannot undo child runs or reset application records. Cancel includes descendants. Use domain commands whenever application state must change with the run.

Prune compacts up to 500 old completed or cancelled runs per call. Repeat until the count reaches zero. It removes journals and signals while retaining the ID, input and outcome for deduplication and lookup. Failed runs remain available for retry. Compaction is irreversible and does not erase personal data from retained fields.

## Testing and worker events

Use an isolated recorder to test producers without infrastructure.

```go
fake := workflow.Fake()
review := workflow.Definition[string, bool]{Name: "review.v1"}
_, err := review.Start(t.Context(), fake.Engine, "draft", models.Options{ID: "doc-7"})
if err != nil {
    t.Fatal(err)
}
fake.AssertStarted(t, review.Name, "doc-7")
```

The recorder supports admission via `Start` and `EnqueueInTransaction` on its default queue. It records the request immediately. Use integration tests for transaction rollback, queue delivery, workers and results. The fake has no global state. Unsupported operations return `workflow.ErrFakeUnsupported`.

Set the optional callback before starting workers.

```go
e.OnEvent = func(event workflow.Event) {
    slog.Info("workflow transition", "queue", event.Queue, "workflow", event.Workflow,
        "id", event.ID, "state", event.State, "failure", event.FailureCode)
}
```

Events report `claimed`, `waiting`, `completed` and `failed` after the corresponding store operation succeeds. Direct engine cancellation reports `cancel_requested` for the requested ID, which can already be terminal. Store-only administration bypasses the callback. Events omit inputs, outputs, panic text and signal values. Keep callbacks fast and concurrency-safe. Panics are contained. These process-local observations can be lost on a crash and must never drive business effects.
