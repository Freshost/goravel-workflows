# Storage and upgrades

Run `./artisan workflows:migrate` before starting dispatchers and workers. The PostgreSQL driver serializes migrations with a transaction advisory lock and records each embedded filename in `gw_migrations`. Inside a Goravel migration, pass the schema ORM to the store. The caller retains commit and rollback ownership. The initial schema can be applied over the prior unversioned package schema. Add a new zero-padded SQL file for each upgrade, in lexical order. Never edit an applied migration. Back up the database before upgrading. There is no automatic downgrade.

For v0.1.2, stop old workers and dispatchers, run `workflows:migrate` and restart on the new version. Migration 003 adds `wait_child` and `failure_code`. Older dispatchers cannot detect a finished child for a new wait.

Run `workflows:migrate` before starting v0.1.3. Migration 004 adds the retry timestamp for isolated schedule failures.

For v0.2.0 stop old dispatchers and workers, run `./artisan workflows:migrate` and restart all processes. Migration 005 adds a shared pause table. Older workers cannot honor a pause. The migrator applies any earlier pending migrations in the same invocation.

## Custom stores

Pass a queue-scoped [contracts.Store](../contracts/store.go) to `workflow.NewWithStore(store, app.MakeQueue(), connection)`. Changing only the Goravel queue driver needs no custom store. Implement these invariants using [PostgreSQL](../drivers/postgres) as a reference.

- Commit creation and a pending wake together. Compare identity and input on duplicate IDs. Reject conflicting reuse with `contracts.ErrConflict`. Join the caller's ORM transaction in `CreateTx` or return an error. Never silently commit separately.
- Reserve due deliveries temporarily. Reoffer lost deliveries. Serialize claims against queue concurrency and partition ordering. Return `sql.ErrNoRows` for ineligible claims. Scope reads, signals, scheduling, children and cancellation to the owning queue.
- Return a generation-bound `contracts.Lease` with the input and opaque JSON journal. Fence every mutation after cancellation, expiry or reassignment with `contracts.ErrLostLease`. Persist checkpoints atomically. Wake waiting parents when children finish.
- Deduplicate signals by run and key. Receive in sequence after the topic cursor through the deadline. Return `sql.ErrNoRows` when absent. Check the cursor again atomically when suspending to avoid losing a concurrent wake.
- Implement `contracts.ChildWaiter` on leases to use durable joins. Check child terminal state during dispatch and claim, including completion racing suspension. Other drivers retain one-second polling. Implement `contracts.FailureRecorder` to store failure codes with terminal transitions.
- Implement `contracts.QueueControl` for pause and bulk retry, `contracts.Monitor` for status and health and `contracts.Operations` for optional administration. Exercise duplicate delivery, rollback, expired claims, cross-queue access and concurrent signals against the real backend before using it.

## Moving from DBOS

[DBOS Go workflows](https://docs.dbos.dev/golang/tutorials/workflow-tutorial) and [DBOS queues](https://docs.dbos.dev/golang/tutorials/queue-tutorial) use DBOS execution state. This package registers typed, versioned definitions with explicit step keys. Goravel workers consume run IDs and a separate dispatcher finds eligible work in the store.

Map each workflow to a definition and each external action to an idempotent step. Preserve business operation IDs. Stop producers, drain DBOS runs and queued work, then stop DBOS workers. Reconcile unresolved work against application records before admitting it again. The schema migration cannot import DBOS history. Keep a consistent database and broker backup for rollback.
