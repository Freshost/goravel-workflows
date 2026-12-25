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

// Exit a separate process after its first checkpoint. The next worker must
// continue without repeating the side effect, even without an acknowledgement.
func TestWorkerProcessExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	child := os.Getenv("WORKFLOW_CRASH_CHILD") == "1"
	store, queue, _ := Fixture(t)
	pool, err := store.DB()
	require.NoError(t, err)
	e, err := New(pool, queue, "nats", "tasks")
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
		if child {
			os.Exit(77)
		}
		return n + 1, nil
	}))
	if child {
		require.NoError(t, e.Resume(ctx, "crash"))
		t.Fatal("worker survived its crash point")
	}
	require.NoError(t, e.Migrate(ctx))
	_, err = pool.Exec("TRUNCATE gw_runs,gw_signals,gw_schedules")
	require.NoError(t, err)
	h, err := d.Start(ctx, e, 40, models.Options{ID: "crash"})
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWorkerProcessExit$")
	cmd.Env = append(os.Environ(), "WORKFLOW_CRASH_CHILD=1")
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, string(output))
	require.Equal(t, 77, exit.ExitCode(), string(output))
	require.Eventually(t, func() bool {
		var expired bool
		return pool.QueryRow("SELECT lease_until < now() FROM gw_runs WHERE id='crash'").Scan(&expired) == nil && expired
	}, 4*time.Second, 50*time.Millisecond)
	deliver(t, e, false)
	n, err := h.Result(ctx)
	require.NoError(t, err)
	require.Equal(t, 42, n)
}
