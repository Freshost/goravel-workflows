package workflow

import (
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func TestManualRetryWaitsForPartitionOwner(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	d := Definition[int, int]{"sequence"}
	for _, id := range []string{"older", "owner"} {
		_, err := d.Start(ctx, e, 1, models.Options{ID: id, Partition: "A"})
		require.NoError(t, err)
	}
	old, err := e.Claim(ctx, "older", 0, time.Minute)
	require.NoError(t, err)
	require.NoError(t, old.Finish(ctx, nil, false))
	owner, err := e.Claim(ctx, "owner", 0, time.Minute)
	require.NoError(t, err)
	require.NoError(t, e.Store.(contracts.Operations).Retry(ctx, "older"))
	_, err = e.Claim(ctx, "older", 0, time.Minute)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, owner.Suspend(ctx, time.Now().Add(-time.Second), "", 0))
	ids, err := e.Due(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"owner"}, ids)
	owner, err = e.Claim(ctx, "owner", 0, time.Minute)
	require.NoError(t, err)
	require.NoError(t, owner.Finish(ctx, []byte("1"), true))
	_, err = e.Claim(ctx, "older", 0, time.Minute)
	require.NoError(t, err)
	require.ErrorIs(t, old.Renew(ctx, time.Minute), contracts.ErrLostLease)
}

func TestGrandchildCannotReenterAncestorPartition(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	d := Definition[int, int]{"tree"}
	_, err := d.Start(ctx, e, 1, models.Options{ID: "root", Partition: "A"})
	require.NoError(t, err)
	root, err := e.Claim(ctx, "root", 0, time.Minute)
	require.NoError(t, err)
	child, err := models.NewRequest(d.Name, e.QueueName(), 2, models.Options{ID: "child", Partition: "B"})
	require.NoError(t, err)
	require.NoError(t, root.Child(ctx, child))
	branch, err := e.Claim(ctx, "child", 0, time.Minute)
	require.NoError(t, err)
	leaf, err := models.NewRequest(d.Name, e.QueueName(), 3, models.Options{ID: "leaf", Partition: "A"})
	require.NoError(t, err)
	require.ErrorIs(t, branch.Child(ctx, leaf), contracts.ErrConflict)
	leaf.Partition = "C"
	require.NoError(t, branch.Child(ctx, leaf))
}
