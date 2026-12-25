package workflow

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/queue"
	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/commands"
	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/drivers/postgres"
	"github.com/freshost/goravel-workflows/models"
)

type cli struct {
	console.Context
	ctx      context.Context
	id, line string
}

func (c *cli) Option(string) string        { return c.id }
func (c *cli) OptionInt(string) int        { return 1 }
func (c *cli) Line(s string)               { c.line = s }
func (c *cli) Value(k any) any             { return c.ctx.Value(k) }
func (c *cli) Done() <-chan struct{}       { return c.ctx.Done() }
func (c *cli) Deadline() (time.Time, bool) { return c.ctx.Deadline() }
func (c *cli) Err() error                  { return c.ctx.Err() }

func TestAdministration(t *testing.T) {
	ctx := t.Context()
	e, orm := engine(t, "database")
	require.NoError(t, e.Migrate(ctx))
	var versions int
	require.NoError(t, orm.Query().Raw("SELECT count(*) FROM gw_migrations").Scan(&versions))
	require.Equal(t, 2, versions)
	store := e.Store.(contracts.Operations)
	actions := commands.Operations(func() (contracts.Operations, error) { return store, nil })
	run := func(name, id string) string {
		c := &cli{ctx: ctx, id: id}
		for _, a := range actions {
			if a.Signature() == "workflows:"+name {
				require.NoError(t, a.Handle(c))
				require.NotContains(t, c.line, "sensitive")
				return c.line
			}
		}
		t.Fatalf("missing command %s", name)
		return ""
	}
	d := Definition[string, string]{"operations.v1"}
	calls, attempts := 0, 0
	require.NoError(t, d.Register(e, func(c *Context, in string) (string, error) {
		_, err := Step(c, "once", Retry{}, func(context.Context) (string, error) { calls++; return in, nil })
		if err != nil {
			return "", err
		}
		return Step(c, "retry", Retry{}, func(context.Context) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errors.New("failure")
			}
			return in, nil
		})
	}))
	h, err := d.Start(ctx, e, "sensitive", models.Options{ID: "first"})
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	require.Contains(t, run("list", ""), "failed")
	require.Contains(t, run("show", h.ID), "retry")
	other := postgres.New(orm, "other")
	_, _, err = other.Read(ctx, h.ID, "")
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.ErrorIs(t, other.Signal(ctx, h.ID, "a", "b", 1), sql.ErrNoRows)
	require.ErrorIs(t, other.Cancel(ctx, h.ID, true), sql.ErrNoRows)
	require.ErrorIs(t, other.Retry(ctx, h.ID), contracts.ErrConflict)
	_, err = other.Show(ctx, h.ID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.Contains(t, run("retry", h.ID), "ready")
	require.ErrorIs(t, store.Retry(ctx, h.ID), contracts.ErrConflict)
	require.NoError(t, e.Signal(ctx, h.ID, "topic", "key", "sensitive"))
	require.NoError(t, e.Resume(ctx, h.ID))
	require.Equal(t, 1, calls)
	require.Equal(t, 2, attempts)
	_, err = d.Start(ctx, e, "sensitive", models.Options{ID: "stop"})
	require.NoError(t, err)
	require.Contains(t, run("cancel", "stop"), "cancelled")
	_, err = orm.Query().Exec("UPDATE gw_runs SET finished_at=now()-interval '2 days' WHERE id='first'")
	require.NoError(t, err)
	require.Contains(t, run("prune", ""), "Compacted 1")
	require.Contains(t, run("prune", ""), "Compacted 0")
	require.NotContains(t, run("show", h.ID), "once")
	_, err = d.Start(ctx, e, "sensitive", models.Options{ID: h.ID})
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	out, err := h.Result(ctx)
	require.NoError(t, err)
	require.Equal(t, "sensitive", out)
	require.Equal(t, 2, attempts)
}

func TestTransientFailureReleasesRun(t *testing.T) {
	ctx := t.Context()
	e, orm := engine(t, "database")
	d := Definition[int, int]{"transient.v1"}
	attempts := 0
	require.NoError(t, d.Register(e, func(c *Context, in int) (int, error) {
		return Step(c, "write", Retry{}, func(context.Context) (int, error) {
			attempts++
			if attempts == 1 {
				return 0, driver.ErrBadConn
			}
			return in, nil
		})
	}))
	h, err := d.Start(ctx, e, 1, models.Options{ID: "transient"})
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	status, err := e.Status(ctx, h.ID)
	require.NoError(t, err)
	require.Equal(t, "waiting", status)
	_, err = orm.Query().Exec("UPDATE gw_runs SET due=now() WHERE id=?", h.ID)
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	status, err = e.Status(ctx, h.ID)
	require.NoError(t, err)
	require.Equal(t, "completed", status)
}

func TestTwoNativeWorkersShareOneClaim(t *testing.T) {
	e, _ := engine(t, "nats")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	e.WithContext(ctx)
	first := make(chan struct{})
	second := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	d := Definition[int, int]{"concurrent.v1"}
	require.NoError(t, d.Register(e, func(c *Context, in int) (int, error) {
		if in == 2 {
			close(second)
			return in, nil
		}
		if calls.Add(1) == 1 {
			close(first)
		}
		select {
		case <-release:
			return in, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}))
	start := func() {
		w := e.Worker()
		done := make(chan error, 1)
		go func() { done <- w.Run() }()
		t.Cleanup(func() { require.NoError(t, w.Shutdown()); require.NoError(t, <-done) })
	}
	h, err := d.Start(ctx, e, 1, models.Options{ID: "one"})
	require.NoError(t, err)
	require.NoError(t, e.Dispatch(ctx))
	start()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, e.queues.Job(wake{e}, []queue.Arg{{Type: "string", Value: h.ID}}).OnConnection("nats").OnQueue("tasks").Dispatch())
	_, err = d.Start(ctx, e, 2, models.Options{ID: "two"})
	require.NoError(t, err)
	require.NoError(t, e.Dispatch(ctx))
	start()
	select {
	case <-second:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(release)
	_, err = h.Result(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
}
