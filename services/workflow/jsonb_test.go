package workflow

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func TestRejectedJSONBIsTerminal(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	ops := e.Store.(contracts.Operations)
	var last Event
	e.OnEvent = func(event Event) { last = event }
	d := Definition[string, any]{"jsonb"}
	require.NoError(t, d.Register(e, func(c *Context, mode string) (any, error) {
		if _, err := Step(c, "saved", Retry{}, func(context.Context) (bool, error) { return true, nil }); err != nil {
			return nil, err
		}
		switch mode {
		case "checkpoint":
			return Step(c, "rejected", Retry{}, func(context.Context) (string, error) { return "bad\x00value", nil })
		case "range":
			return json.Number("1e200000"), nil
		default:
			return "bad\x00value", nil
		}
	}))
	for _, tc := range []struct{ mode, code string }{
		{"checkpoint", "checkpoint_encoding"},
		{"result", "result_encoding"},
		{"range", "result_encoding"},
	} {
		h, err := d.Start(ctx, e, tc.mode, models.Options{ID: tc.mode})
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, h.ID))
		require.Equal(t, h.ID, last.ID)
		require.Equal(t, "failed", last.State)
		require.Equal(t, tc.code, last.FailureCode)
		require.NoError(t, e.Resume(ctx, h.ID))
		history, err := ops.Show(ctx, h.ID)
		require.NoError(t, err)
		require.Equal(t, "failed", history.Status)
		require.Equal(t, tc.code, history.FailureCode)
		require.EqualValues(t, 1, history.Generation)
		require.Len(t, history.Steps, 1)
		require.Equal(t, "saved", history.Steps[0].Key)
		require.True(t, history.Steps[0].Completed)
		_, output, err := e.Store.Read(ctx, h.ID, "")
		require.NoError(t, err)
		require.Empty(t, output)
		require.ErrorIs(t, ops.Retry(ctx, h.ID), contracts.ErrConflict)
	}
	n, err := e.Store.(contracts.QueueControl).RetryAll(ctx, "")
	require.NoError(t, err)
	require.Zero(t, n)
}
