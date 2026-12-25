package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
	"github.com/stretchr/testify/require"
)

func TestScheduleIsolation(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	_, err := db.Query().Exec(`INSERT INTO gw_schedules (name,queue,workflow,zone,expression,input,next_at) VALUES
 ('broken','tasks','tick','UTC','invalid','{}',now()-interval '1 minute'),
 ('valid','tasks','tick','UTC','* * * * *','{}',now())`)
	require.NoError(t, err)
	d := Definition[int, int]{"manual"}
	_, err = d.Start(ctx, e, 1, models.Options{ID: "manual"})
	require.NoError(t, err)
	ids, err := e.Due(ctx)
	require.NoError(t, err)
	require.Contains(t, ids, "manual")
	var isolated bool
	require.NoError(t, db.Query().Raw(`SELECT bool_and(CASE WHEN name='broken' THEN retry_after>now() ELSE next_at>now() END) FROM gw_schedules`).Scan(&isolated))
	require.True(t, isolated)
}

func TestPartitionAndRetryGuards(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	d := Definition[int, int]{"parent"}
	_, err := d.Start(ctx, e, 1, models.Options{ID: "parent", Partition: "A"})
	require.NoError(t, err)
	claim, err := e.Claim(ctx, "parent", 0, time.Minute)
	require.NoError(t, err)
	child, err := models.NewRequest("child", "tasks", 1, models.Options{ID: "child", Partition: "A"})
	require.NoError(t, err)
	require.ErrorIs(t, claim.Child(ctx, child), contracts.ErrConflict)
	for _, journal := range []string{`{"join":{"Kind":"child:x","Failure":"failed"}}`, `{"wait":{"Kind":"signal:x","Failure":"timeout"}}`} {
		_, err = db.Query().Exec("UPDATE gw_runs SET status='failed',journal=?::jsonb WHERE id='parent'", journal)
		require.NoError(t, err)
		require.ErrorIs(t, e.Store.(contracts.Operations).Retry(ctx, "parent"), contracts.ErrConflict)
	}
}

func TestBrokerProbeAndAutomaticRetention(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	e, db := engine(t, "database")
	e.BrokerHealth = func(ctx context.Context, queue string) error {
		require.Equal(t, "tasks", queue)
		return errors.New("unavailable")
	}
	checked, err := e.CheckBroker(ctx)
	require.True(t, checked)
	require.Error(t, err)
	_, err = db.Query().Exec(`INSERT INTO gw_runs(id,workflow,queue,partition_key,priority,input,status,finished_at) SELECT 'old-'||n,'job','tasks','',0,'{}','completed',now()-interval '2 days' FROM generate_series(1,501) AS n`)
	require.NoError(t, err)
	e.RetentionDays = 1
	done := make(chan error, 1)
	go func() { done <- e.RunDispatcher(ctx) }()
	require.Eventually(t, func() bool {
		var count int
		err := db.Query().Raw("SELECT count(*) FROM gw_runs WHERE pruned_at IS NOT NULL").Scan(&count)
		return err == nil && count == 501
	}, 3*time.Second, 50*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestDispatchDrainsBoundedBatches(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	const capacity = maxBatchesPerCycle * contracts.DueBatchSize
	_, err := db.Query().Exec(`INSERT INTO gw_runs (id,workflow,queue,partition_key,priority,input)
 SELECT 'run-'||n,'job','tasks','',0,'{}' FROM generate_series(1,?::int) AS n`, capacity+1)
	require.NoError(t, err)
	for _, want := range []int{capacity, capacity + 1} {
		require.NoError(t, e.Dispatch(ctx))
		var count int
		require.NoError(t, db.Query().Raw("SELECT count(*) FROM jobs WHERE queue='tasks'").Scan(&count))
		require.Equal(t, want, count)
	}
}
