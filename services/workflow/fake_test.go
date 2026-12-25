package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/models"
)

func TestFakeUnsupportedOperations(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	e := Fake().Engine
	d := Definition[int, int]{Name: "example"}
	require.NoError(t, d.Register(e, func(*Context, int) (int, error) { t.Fatal("fake executed a handler"); return 0, nil }))
	h, err := d.Start(ctx, e, 1, models.Options{ID: "first"})
	require.NoError(t, err)
	_, err = h.Result(ctx)
	require.ErrorIs(t, err, ErrFakeUnsupported)
	_, err = e.Schedules(ctx, "")
	require.ErrorIs(t, err, ErrFakeUnsupported)
	_, err = e.CheckBroker(ctx)
	require.ErrorIs(t, err, ErrFakeUnsupported)
	_, err = e.Snapshot(ctx)
	require.ErrorIs(t, err, ErrFakeUnsupported)
	for _, err := range []error{
		e.Migrate(ctx), e.Schedule(ctx, models.Schedule{}), e.Unschedule(ctx, "job"),
		e.Dispatch(ctx), e.Resume(ctx, h.ID), e.Signal(ctx, h.ID, "topic", "key", true), e.Cancel(ctx, h.ID, true),
		e.RunDispatcher(ctx), e.Worker().Run(), e.Worker().Shutdown(),
	} {
		require.ErrorIs(t, err, ErrFakeUnsupported)
	}
}
