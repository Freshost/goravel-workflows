package workflow

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

// Exit mid-step after an external write and before its checkpoint. The next worker must
// continue without repeating the side effect, even without an acknowledgement.
func TestWorkerProcessExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	child := os.Getenv("WORKFLOW_CRASH_CHILD") == "1"
	store, queue, _ := Fixture(t)
	e, err := New(store, queue, "nats", "tasks")
	require.NoError(t, err)
	e.lease = time.Second
	d := Definition[int, int]{"recover.v1"}
	require.NoError(t, d.Register(e, func(c *Context, in int) (int, error) {
		n, err := Step(c, "first", Retry{}, func(context.Context) (int, error) {
			if !child {
				return 0, contracts.ErrConflict
			}
			return in + 1, nil
		})
		if err != nil {
			return 0, err
		}
		return Step(c, "second", Retry{}, func(context.Context) (int, error) {
			// The external service deduplicates a replay after losing its acknowledgement.
			_, err := store.Query().Exec("INSERT INTO crash_receipts(id) VALUES (?) ON CONFLICT DO NOTHING", c.ID+"/second")
			if err != nil {
				return 0, err
			}
			if child {
				os.Exit(77)
			}
			return n + 1, nil
		})
	}))
	if child {
		require.NoError(t, e.Resume(ctx, "crash"))
		t.Fatal("worker survived its crash point")
	}
	require.NoError(t, e.Migrate(ctx))
	_, err = store.Query().Exec("CREATE TABLE IF NOT EXISTS crash_receipts(id text PRIMARY KEY); TRUNCATE gw_runs,gw_signals,gw_schedules,crash_receipts")
	require.NoError(t, err)
	h, err := d.Start(ctx, e, 40, models.Options{ID: "crash"})
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWorkerProcessExit$")
	cmd.Env = append(os.Environ(), "WORKFLOW_CRASH_CHILD=1")
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, string(output))
	require.Equal(t, 77, exit.ExitCode(), string(output))
	var count int
	require.NoError(t, store.Query().Raw("SELECT count(*) FROM crash_receipts").Scan(&count))
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool {
		var expired bool
		return store.Query().Raw("SELECT lease_until < now() FROM gw_runs WHERE id='crash'").Scan(&expired) == nil && expired
	}, 4*time.Second, 50*time.Millisecond)
	deliver(t, e, false)
	n, err := h.Result(ctx)
	require.NoError(t, err)
	require.Equal(t, 42, n)
	require.NoError(t, store.Query().Raw("SELECT count(*) FROM crash_receipts").Scan(&count))
	require.Equal(t, 1, count)
}

func TestMissingDefinitionDefersWithoutLosingRun(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	d := Definition[int, int]{"delayed"}
	h, err := d.Start(ctx, e, 42, models.Options{ID: "later"})
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	require.NoError(t, e.Resume(ctx, h.ID))
	ops := e.Store.(contracts.Operations)
	waiting, err := ops.Show(ctx, h.ID)
	require.NoError(t, err)
	require.Equal(t, "waiting", waiting.Status)
	require.Equal(t, "definition_unavailable", waiting.FailureCode)
	require.EqualValues(t, 1, waiting.Generation)
	require.True(t, waiting.Due.After(time.Now().Add(30*time.Second)))
	require.NoError(t, d.Register(e, func(c *Context, n int) (int, error) { return n, nil }))
	_, err = db.Query().Exec("UPDATE gw_runs SET due=now(),dispatch_after=now() WHERE id=?", h.ID)
	require.NoError(t, err)
	deliver(t, e, false)
	completed, err := ops.Show(ctx, h.ID)
	require.NoError(t, err)
	require.Equal(t, "completed", completed.Status)
	require.Empty(t, completed.FailureCode)
	n, err := h.Result(ctx)
	require.NoError(t, err)
	require.Equal(t, 42, n)
}
