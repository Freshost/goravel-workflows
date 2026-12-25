package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func engine(t *testing.T, connection string) (*Engine, orm.Orm) {
	t.Helper()
	store, queue, _ := Fixture(t)
	e, err := New(store, queue, connection, "tasks")
	require.NoError(t, err)
	require.NoError(t, e.Migrate(t.Context()))
	_, err = store.Query().Exec("TRUNCATE gw_runs,gw_signals,gw_schedules")
	require.NoError(t, err)
	return e, store
}

func TestMigrationPreservesCallerTransaction(t *testing.T) {
	e, db := engine(t, "database")
	original := db.Query()
	tx, err := original.Begin()
	require.NoError(t, err)
	defer db.SetQuery(original)
	defer tx.Rollback()
	db.SetQuery(tx)
	legacy, err := os.ReadFile("../../migrations/001_workflows.sql")
	require.NoError(t, err)
	_, err = tx.Exec("CREATE SCHEMA upgrade_test; SET LOCAL search_path TO upgrade_test")
	require.NoError(t, err)
	_, err = tx.Exec(string(legacy))
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO gw_runs (id,workflow,queue,partition_key,priority,input,journal,status) VALUES ('legacy','sample','tasks','',0,'{}','{"first":{"Kind":"step","Data":42}}','completed')`)
	require.NoError(t, err)
	_, err = tx.Exec("SAVEPOINT before_probe")
	require.NoError(t, err)
	_, err = e.Snapshot(t.Context())
	require.Error(t, err)
	_, err = tx.Exec("ROLLBACK TO SAVEPOINT before_probe")
	require.NoError(t, err)
	require.NoError(t, e.Migrate(t.Context()))
	require.NoError(t, e.Migrate(t.Context()))
	_, err = e.Snapshot(t.Context())
	require.NoError(t, err)
	var preserved bool
	require.NoError(t, tx.Raw("SELECT finished_at IS NOT NULL AND failure_code='' AND wait_child IS NULL AND journal->'first'->>'Data'='42' FROM gw_runs WHERE id='legacy'").Scan(&preserved))
	require.True(t, preserved)
	require.NoError(t, tx.Rollback())
}

func deliver(t *testing.T, e *Engine, drop bool) {
	t.Helper()
	require.NoError(t, e.Dispatch(t.Context()))
	d, err := e.queues.Connection(e.connection)
	require.NoError(t, err)
	j, err := d.Pop(e.name)
	require.NoError(t, err)
	task := j.Task()
	if !drop {
		require.NoError(t, task.Job.Handle(task.Args[0].Value))
	}
	require.NoError(t, j.Delete())
}

func TestRecovery(t *testing.T) {
	for _, conn := range []string{"database", "nats"} {
		t.Run(conn, func(t *testing.T) {
			ctx := t.Context()
			e, store := engine(t, conn)
			db := store.Query()
			d := Definition[int, int]{"approval.v1"}
			o := models.Options{ID: "first"}
			rollback := errors.New("rollback")
			err := store.Transaction(func(tx orm.Query) error {
				_, err := d.EnqueueInTransaction(e, tx, 4, o)
				if err != nil {
					return err
				}
				return rollback
			})
			require.ErrorIs(t, err, rollback)
			_, err = e.Status(ctx, o.ID)
			require.ErrorIs(t, err, sql.ErrNoRows)
			require.NoError(t, store.Transaction(func(tx orm.Query) error { _, err := d.EnqueueInTransaction(e, tx, 4, o); return err }))
			h, err := d.Start(ctx, e, 4, o)
			require.NoError(t, err)
			_, err = d.Start(ctx, e, 5, o)
			require.ErrorIs(t, err, contracts.ErrConflict)
			var calls int
			run := func(c *Context, in int) (int, error) {
				n, err := Step(c, "once", Retry{}, func(context.Context) (int, error) { calls++; return in * 2, nil })
				if err != nil {
					return 0, err
				}
				value, err := WaitForSignal[int](c, "approval", "answer", time.Minute)
				return n + value, err
			}
			require.NoError(t, d.Register(e, run))
			deliver(t, e, true)
			_, err = db.Exec("UPDATE gw_runs SET dispatch_after=now()")
			require.NoError(t, err)
			deliver(t, e, false)
			status, err := e.Status(ctx, h.ID)
			require.NoError(t, err)
			require.Equal(t, "waiting", status)
			restarted, err := New(store, e.queues, conn, "tasks")
			require.NoError(t, err)
			require.NoError(t, d.Register(restarted, run))
			for range 2 {
				require.NoError(t, restarted.Signal(ctx, h.ID, "answer", "reply", 2))
			}
			require.ErrorIs(t, restarted.Signal(ctx, h.ID, "answer", "reply", 3), contracts.ErrConflict)
			deliver(t, restarted, false)
			require.NoError(t, restarted.Resume(ctx, h.ID))
			wait, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			result, err := h.Result(wait)
			require.NoError(t, err)
			require.Equal(t, 10, result)
			require.Equal(t, 1, calls)
		})
	}
}

func TestPartitionRetryAndFailure(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	d := Definition[string, string]{"ordered.v1"}
	var order []string
	transient := errors.New("temporary")
	require.NoError(t, d.Register(e, func(c *Context, in string) (string, error) {
		return Step(c, "apply", Retry{MaxRetries: 7, Base: time.Millisecond, Retryable: func(err error) bool { return err == transient }}, func(context.Context) (string, error) {
			order = append(order, in)
			if in == "create" {
				if len(order) == 1 {
					return "", transient
				}
				return "", errors.New("permanent")
			}
			return in, nil
		})
	}))
	for i, id := range []string{"delete", "create"} {
		_, err := d.Start(ctx, e, id, models.Options{ID: id, Partition: "zone", Priority: int64(2 - i)})
		require.NoError(t, err)
	}
	for _, id := range []string{"delete", "create", "delete"} {
		require.NoError(t, e.Resume(ctx, id))
	}
	require.Equal(t, []string{"create"}, order)
	time.Sleep(5 * time.Millisecond)
	require.NoError(t, e.Resume(ctx, "create"))
	require.NoError(t, e.Resume(ctx, "delete"))
	require.Equal(t, []string{"create", "create", "delete"}, order)
	state, err := e.Status(ctx, "create")
	require.NoError(t, err)
	require.Equal(t, "failed", state)
}

func TestFenceAndLimit(t *testing.T) {
	ctx := t.Context()
	e, store := engine(t, "database")
	db := store.Query()
	e.Limit = 1
	d := Definition[int, int]{"sum.v1"}
	var calls atomic.Int32
	require.NoError(t, d.Register(e, func(c *Context, n int) (int, error) { calls.Add(1); return n, nil }))
	for _, id := range []string{"a", "b"} {
		_, err := d.Start(ctx, e, 1, models.Options{ID: id})
		require.NoError(t, err)
	}
	stale, err := e.Claim(ctx, "a", e.Limit, e.lease)
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, "a"))
	require.NoError(t, e.Resume(ctx, "b"))
	require.Zero(t, calls.Load())
	_, err = db.Exec("UPDATE gw_runs SET lease_until=now() WHERE id='a'")
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, "a"))
	require.ErrorIs(t, stale.Finish(ctx, nil, false), contracts.ErrLostLease)
	require.ErrorIs(t, stale.Renew(ctx, time.Minute), contracts.ErrLostLease)
	require.ErrorIs(t, stale.Checkpoint(ctx, []byte("{}")), contracts.ErrLostLease)
	require.ErrorIs(t, stale.Suspend(ctx, time.Now(), "", 0), contracts.ErrLostLease)
	require.ErrorIs(t, stale.Child(ctx, models.Request{}), contracts.ErrLostLease)
	_, _, err = stale.Receive(ctx, "topic", 0, time.Now())
	require.ErrorIs(t, err, contracts.ErrLostLease)
	require.NoError(t, e.Resume(ctx, "b"))
	require.EqualValues(t, 2, calls.Load())
}

func TestChildrenAndCancellation(t *testing.T) {
	ctx := t.Context()
	e, store := engine(t, "database")
	db := store.Query()
	d := Definition[int, int]{"tree.v1"}
	require.NoError(t, d.Register(e, func(c *Context, n int) (int, error) {
		if n != 0 {
			return n, nil
		}
		a, err := d.Child(c, 1, models.Options{ID: c.ID + "a"})
		if err != nil {
			return 0, err
		}
		b, err := d.Child(c, 2, models.Options{ID: c.ID + "b"})
		if err != nil {
			return 0, err
		}
		x, err := a.Await(c, "a", time.Minute)
		if err != nil {
			return 0, err
		}
		y, err := b.Await(c, "b", time.Minute)
		return x + y, err
	}))
	for _, id := range []string{"parent", "cancel"} {
		_, err := d.Start(ctx, e, 0, models.Options{ID: id})
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, id))
	}
	var waiting bool
	require.NoError(t, db.Raw("SELECT wait_child='parenta' AND due>now()+interval '30 seconds' FROM gw_runs WHERE id='parent'").Scan(&waiting))
	require.True(t, waiting)
	require.NoError(t, e.Cancel(ctx, "cancel", true))
	for _, id := range []string{"cancel", "cancela", "cancelb"} {
		state, err := e.Status(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "cancelled", state)
	}
	for _, id := range []string{"parenta", "parentb"} {
		require.NoError(t, e.Resume(ctx, id))
	}
	ids, err := e.Due(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"parent"}, ids)
	require.NoError(t, e.Resume(ctx, "parent"))
	wait, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	result, err := Lookup[int](e, "parent").Result(wait)
	require.NoError(t, err)
	require.Equal(t, 3, result)
}

func TestCron(t *testing.T) {
	e, store := engine(t, "database")
	db := store.Query()
	ctx := t.Context()
	s := models.Schedule{Name: "tenant.task", Workflow: "tick.v1", Expression: "0 8 * * *", Zone: "Europe/Prague", Input: json.RawMessage("42")}
	require.NoError(t, e.Schedule(ctx, s))
	list, err := e.Schedules(ctx, "tenant.")
	require.NoError(t, err)
	require.Len(t, list, 1)
	_, err = db.Exec("UPDATE gw_schedules SET next_at=now()-interval '2 hours'")
	require.NoError(t, err)
	_, err = e.Due(ctx)
	require.NoError(t, err)
	var count int
	require.NoError(t, db.Raw("SELECT count(*) FROM gw_runs").Scan(&count))
	require.Zero(t, count)
	_, err = db.Exec("UPDATE gw_schedules SET next_at=date_trunc('minute',now())")
	require.NoError(t, err)
	_, err = e.Due(ctx)
	require.NoError(t, err)
	_, err = e.Due(ctx)
	require.NoError(t, err)
	require.NoError(t, db.Raw("SELECT count(*) FROM gw_runs").Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, e.Unschedule(ctx, s.Name))
}

func TestDisconnectedPublisher(t *testing.T) {
	ctx := t.Context()
	e, store := engine(t, "nats")
	db := store.Query()
	d := Definition[int, int]{"outage.v1"}
	_, err := d.Start(ctx, e, 1, models.Options{ID: "outage"})
	require.NoError(t, err)
	_, broken, nc := Fixture(t)
	nc.Close()
	offline, err := New(store, broken, "nats", "tasks")
	require.NoError(t, err)
	require.Error(t, offline.Dispatch(ctx))
	state, err := e.Status(ctx, "outage")
	require.NoError(t, err)
	require.Equal(t, "ready", state)
	_, err = db.Exec("UPDATE gw_runs SET dispatch_after=now()")
	require.NoError(t, err)
	require.NoError(t, d.Register(e, func(c *Context, n int) (int, error) { return n, nil }))
	deliver(t, e, false)
	state, err = e.Status(ctx, "outage")
	require.NoError(t, err)
	require.Equal(t, "completed", state)
}

func TestNativeWorker(t *testing.T) {
	for _, conn := range []string{"database", "nats"} {
		t.Run(conn, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 12*time.Second)
			defer stop()
			e, _ := engine(t, conn)
			d := Definition[int, int]{"timer.v1"}
			started := make(chan struct{}, 2)
			require.NoError(t, d.Register(e, func(c *Context, n int) (int, error) {
				started <- struct{}{}
				Sleep(c, "brief", 100*time.Millisecond)
				_, err := WaitForSignal[string](c, "deadline", "missing", 100*time.Millisecond)
				if errors.Is(err, context.DeadlineExceeded) {
					return n, nil
				}
				return 0, err
			}))
			h, err := d.Start(ctx, e, 42, models.Options{ID: "native"})
			require.NoError(t, err)
			dispatcher := make(chan error, 1)
			go func() { dispatcher <- e.RunDispatcher(ctx) }()
			defer func() {
				stop()
				select {
				case err := <-dispatcher:
					require.ErrorIs(t, err, context.Canceled)
				case <-time.After(3 * time.Second):
					t.Fatal("dispatcher did not stop")
				}
			}()
			worker := e.Worker()
			done := make(chan error, 1)
			go func() { done <- worker.Run() }()
			select {
			case <-started:
			case err := <-done:
				t.Fatalf("early stop: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			defer func() { require.NoError(t, worker.Shutdown()); require.NoError(t, <-done) }()
			require.Eventually(t, func() bool {
				state, err := e.Status(ctx, h.ID)
				return err == nil && state == "completed"
			}, 10*time.Second, 50*time.Millisecond)
			n, err := h.Result(ctx)
			require.NoError(t, err)
			require.Equal(t, 42, n)
		})
	}
}

func TestRecheckPreservesStepsAndReleasesClaim(t *testing.T) {
	e, _ := engine(t, "nats")
	ctx := t.Context()
	d := Definition[int, int]{"observe.v1"}
	attempts, calls := 0, 0
	require.NoError(t, d.Register(e, func(c *Context, n int) (int, error) {
		v, err := Step(c, "start", Retry{}, func(context.Context) (int, error) { calls++; return n, nil })
		if err != nil {
			return 0, err
		}
		attempts++
		if attempts < 2 {
			return 0, RecheckAfter(time.Millisecond)
		}
		return v, nil
	}))
	h, err := d.Start(ctx, e, 7, models.Options{ID: "observe"})
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	status, err := e.Status(ctx, h.ID)
	require.NoError(t, err)
	require.Equal(t, "waiting", status)
	time.Sleep(5 * time.Millisecond)
	require.NoError(t, e.Resume(ctx, h.ID))
	wait, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	n, err := h.Result(wait)
	require.NoError(t, err)
	require.Equal(t, 7, n)
	require.Equal(t, 1, calls)
}

func TestChildCancelledBeforeParentSuspends(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	d := Definition[int, bool]{"join.v1"}
	require.NoError(t, d.Register(e, func(c *Context, _ int) (bool, error) {
		h, err := d.Child(c, 1, models.Options{ID: "child"})
		if err != nil {
			return false, err
		}
		_, err = h.Await(c, "join", 0)
		return errors.Is(err, ErrCancelled), nil
	}))
	h, err := d.Start(ctx, e, 0, models.Options{ID: "parent"})
	require.NoError(t, err)
	parent, err := e.Claim(ctx, h.ID, 0, e.lease)
	require.NoError(t, err)
	child, err := models.NewRequest(d.Name, e.QueueName(), 1, models.Options{ID: "child"})
	require.NoError(t, err)
	require.NoError(t, parent.Child(ctx, child))
	require.NoError(t, e.Cancel(ctx, "child", false))
	require.NoError(t, parent.Lease.(contracts.ChildWaiter).SuspendChild(ctx, "child", time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)))
	ids, err := e.Due(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{h.ID}, ids)
	require.NoError(t, e.Resume(ctx, h.ID))
	wait, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ok, err := h.Result(wait)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestAwaitRequiresOwnChild(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	d := Definition[string, bool]{"join"}
	require.NoError(t, d.Register(e, func(c *Context, id string) (bool, error) {
		return Lookup[bool](e, id).Await(c, "join", 0)
	}))
	ops := e.Store.(contracts.Operations)
	for _, id := range []string{"missing", "parent-missing"} {
		h, err := d.Start(ctx, e, id, models.Options{ID: "parent-" + id})
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, h.ID))
		require.NoError(t, e.Resume(ctx, h.ID))
		history, err := ops.Show(ctx, h.ID)
		require.NoError(t, err)
		require.Equal(t, "failed", history.Status)
		require.Equal(t, "child_not_found", history.FailureCode)
		require.EqualValues(t, 1, history.Generation)
		require.ErrorIs(t, ops.Retry(ctx, h.ID), contracts.ErrConflict)
	}
}

func TestAwaitUsesChildFinishTime(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	d := Definition[string, bool]{"join"}
	require.NoError(t, d.Register(e, func(c *Context, id string) (bool, error) {
		if id == "" {
			return true, nil
		}
		child, err := d.Child(c, "", models.Options{ID: id})
		if err != nil {
			return false, err
		}
		return child.Await(c, "join", time.Minute)
	}))
	deadline := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	for _, tc := range []struct {
		id           string
		offset       time.Duration
		status, code string
	}{
		{"early", -time.Second, "completed", ""},
		{"exact", 0, "completed", ""},
		{"late", time.Second, "failed", "timeout"},
	} {
		h, err := d.Start(ctx, e, tc.id, models.Options{ID: "parent-" + tc.id})
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, h.ID))
		require.NoError(t, e.Resume(ctx, tc.id))
		// Replay after both the deadline and child completion without sleeping.
		_, err = db.Query().Exec("UPDATE gw_runs SET finished_at=? WHERE id=?", deadline.Add(tc.offset), tc.id)
		require.NoError(t, err)
		_, err = db.Query().Exec("UPDATE gw_runs SET journal=jsonb_set(journal,'{join,Until}',to_jsonb(?::text)), due=? WHERE id=?", deadline.Format(time.RFC3339), deadline, h.ID)
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, h.ID))
		history, err := e.Store.(contracts.Operations).Show(ctx, h.ID)
		require.NoError(t, err)
		require.Equal(t, tc.status, history.Status, tc.id)
		require.Equal(t, tc.code, history.FailureCode, tc.id)
	}
}
