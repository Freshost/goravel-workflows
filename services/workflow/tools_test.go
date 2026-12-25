package workflow

import (
	"database/sql"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/freshost/goravel-workflows/commands"
	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/drivers/postgres"
	"github.com/freshost/goravel-workflows/models"
	frameworkconsole "github.com/goravel/framework/console"
	"github.com/stretchr/testify/require"
)

type makeArgs struct {
	cli
	name string
}

func (c *makeArgs) Argument(int) string { return c.name }
func (c *makeArgs) Arguments() []string { return []string{c.name} }

func TestWorkflowGenerator(t *testing.T) {
	m := commands.MakeWorkflow{Directory: t.TempDir()}
	args := &makeArgs{name: "ReviewDocument"}
	require.NoError(t, m.Handle(args))
	file := filepath.Join(m.Directory, "review_document_workflow.go")
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Contains(t, string(data), "RegisterReviewDocument")
	_, err = parser.ParseFile(token.NewFileSet(), file, data, 0)
	require.NoError(t, err)
	require.ErrorIs(t, m.Handle(args), os.ErrExist)
	args.name = "../Unsafe"
	require.Error(t, m.Handle(args))
}

func TestFakeAdmission(t *testing.T) {
	f := Fake()
	d := Definition[int, int]{"test.v1"}
	o := models.Options{ID: "first"}
	_, err := d.Start(t.Context(), f.Engine, 1, o)
	require.NoError(t, err)
	f.AssertStarted(t, d.Name, o.ID)
	_, err = d.Start(t.Context(), f.Engine, 2, o)
	require.ErrorIs(t, err, contracts.ErrConflict)
	_, err = d.EnqueueInTransaction(f.Engine, nil, 3, models.Options{ID: "tx"})
	require.NoError(t, err)
	f.AssertStarted(t, d.Name, "tx")
}

func TestQueueControls(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	ops := e.Store.(contracts.Operations)
	actions := commands.Operations(func() (contracts.Operations, error) { return ops, nil })
	args := &cli{ctx: ctx, Context: frameworkconsole.NewCliContext(ctx, nil, nil)}
	call := func(cmd string) error {
		for _, c := range actions {
			if c.Signature() == "workflows:"+cmd {
				return c.Handle(args)
			}
		}
		return errors.New("unknown command")
	}
	_, err := db.Query().Exec(`INSERT INTO gw_runs(id,workflow,queue,partition_key,priority,input,status) VALUES
 ('a','A','tasks','',0,'{}','failed'),('b','B','tasks','',0,'{}','failed'),('c','A','other','',0,'{}','failed')`)
	require.NoError(t, err)
	require.NoError(t, call("pause"))
	defer call("resume")
	args.all = true
	args.filter = "A"
	args.id = "a"
	require.Error(t, call("retry"))
	args.id = ""
	require.NoError(t, call("retry"))
	require.Contains(t, args.line, "Requeued 1")
	state, err := e.Status(ctx, "b")
	require.NoError(t, err)
	require.Equal(t, "failed", state)
	args.filter = ""
	require.NoError(t, call("retry"))
	require.Contains(t, args.line, "Requeued 1")
	other := postgres.New(db, "other")
	status, err := other.Snapshot(ctx)
	require.NoError(t, err)
	require.False(t, status.Paused)
	require.EqualValues(t, 1, status.Failed)
	peer := postgres.New(db, "tasks")
	status, err = peer.Snapshot(ctx)
	require.NoError(t, err)
	require.True(t, status.Paused)
	ids, err := e.Due(ctx)
	require.NoError(t, err)
	require.Empty(t, ids)
	_, err = peer.Claim(ctx, "a", 0, time.Minute)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, call("resume"))
	ids, err = peer.Due(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"a", "b"}, ids)
}

func TestWorkerEvents(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	var events []Event
	e.OnEvent = func(event Event) {
		events = append(events, event)
		if event.State == "claimed" {
			panic("observer failure")
		}
	}
	d := Definition[int, bool]{"events.v1"}
	require.NoError(t, d.Register(e, func(c *Context, n int) (bool, error) {
		if n == 0 {
			return false, errors.New("sensitive")
		}
		return WaitForSignal[bool](c, "wait", "answer", time.Minute)
	}))
	for _, n := range []int{0, 1} {
		id := []string{"failed", "wait"}[n]
		_, err := d.Start(ctx, e, n, models.Options{ID: id})
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, id))
	}
	require.NoError(t, e.Signal(ctx, "wait", "answer", "one", true))
	require.NoError(t, e.Resume(ctx, "wait"))
	require.Len(t, events, 6)
	require.Equal(t, Event{Queue: "tasks", ID: "failed", Workflow: d.Name, State: "failed", FailureCode: "handler_error"}, events[1])
	require.Equal(t, "waiting", events[3].State)
	require.Equal(t, "completed", events[5].State)
}
