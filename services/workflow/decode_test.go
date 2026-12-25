package workflow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func TestDecodeFailureIsTerminal(t *testing.T) {
	ctx := t.Context()
	e, db := engine(t, "database")
	d := Definition[string, bool]{"decode"}
	require.NoError(t, d.Register(e, func(c *Context, mode string) (bool, error) {
		switch mode {
		case "journal", "missing-kind", "null-record", "missing-result", "unknown-failure":
			t.Fatal("entered handler with corrupted journal")
			return false, nil
		case "step":
			return Step(c, "saved", Retry{}, func(context.Context) (bool, error) {
				t.Fatal("replayed the external action")
				return false, nil
			})
		case "child":
			return Lookup[bool](e, "child-id").Await(c, "saved", 0)
		default:
			return WaitForSignal[bool](c, "answer", "approval", 0)
		}
	}))
	for _, tc := range []struct {
		mode, code string
		signal     any
		journal    string
	}{
		{"signal", "signal_decoding", "sensitive", ""},
		{"null", "signal_decoding", nil, ""},
		{"input", "input_decoding", nil, ""},
		{"journal", "journal_decoding", nil, "[]"},
		{"missing-kind", "journal_decoding", nil, `{"saved":{}}`},
		{"null-record", "journal_decoding", nil, `{"saved":null}`},
		{"missing-result", "journal_decoding", nil, `{"saved":{"Kind":"step"}}`},
		{"unknown-failure", "journal_decoding", nil, `{"saved":{"Kind":"step","Data":true,"Failure":"unknown"}}`},
		{"step", "step_decoding", nil, `{"saved":{"Kind":"step","Data":"sensitive"}}`},
		{"child", "child_decoding", nil, `{"saved":{"Kind":"child:child-id","Data":"sensitive"}}`},
	} {
		h, err := d.Start(ctx, e, tc.mode, models.Options{ID: tc.mode})
		require.NoError(t, err)
		switch {
		case tc.mode == "input":
			_, err = db.Query().Exec("UPDATE gw_runs SET input='123' WHERE id=?", h.ID)
		case tc.journal != "":
			_, err = db.Query().Exec("UPDATE gw_runs SET journal=?::jsonb WHERE id=?", tc.journal, h.ID)
		default:
			err = e.Signal(ctx, h.ID, "approval", "one", tc.signal)
		}
		require.NoError(t, err)
		require.NoError(t, e.Resume(ctx, h.ID))
		require.NoError(t, e.Resume(ctx, h.ID))
		history, err := e.Store.(contracts.Operations).Show(ctx, h.ID)
		require.NoError(t, err)
		require.Equal(t, "failed", history.Status)
		require.Equal(t, tc.code, history.FailureCode)
		require.EqualValues(t, 1, history.Generation)
		require.ErrorIs(t, e.Store.(contracts.Operations).Retry(ctx, h.ID), contracts.ErrConflict)
	}
	n, err := e.Store.(contracts.QueueControl).RetryAll(ctx, "")
	require.NoError(t, err)
	require.Zero(t, n)
	require.Nil(t, decodePayload[*bool]([]byte("null"), "signal_decoding"))
}

type nullableResult struct{ Null bool }

func (r *nullableResult) UnmarshalJSON(data []byte) error {
	r.Null = string(data) == "null"
	return nil
}

func TestHandleResultRespectsNullability(t *testing.T) {
	ctx := t.Context()
	e, _ := engine(t, "database")
	d := Definition[int, *bool]{"nullable"}
	require.NoError(t, d.Register(e, func(*Context, int) (*bool, error) { return nil, nil }))
	h, err := d.Start(ctx, e, 1, models.Options{ID: "nullable"})
	require.NoError(t, err)
	require.NoError(t, e.Resume(ctx, h.ID))
	ptr, err := h.Result(ctx)
	require.NoError(t, err)
	require.Nil(t, ptr)
	_, err = Lookup[bool](e, h.ID).Result(ctx)
	require.ErrorContains(t, err, "null")
	result, err := Lookup[nullableResult](e, h.ID).Result(ctx)
	require.NoError(t, err)
	require.True(t, result.Null)
}
