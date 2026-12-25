package workflow

import (
	"context"
	"log/slog"
)

// Event is a best-effort worker observation. It contains no workflow payloads.
type Event struct {
	Queue, ID, Workflow, State, FailureCode string
}

func (e *Engine) emit(event Event) {
	if e.OnEvent == nil {
		return
	}
	defer func() {
		if recover() != nil {
			slog.Error("workflow observer panicked", "queue", e.name)
		}
	}()
	event.Queue = e.name
	e.OnEvent(event)
}

// Cancel reports the accepted request. A terminal run may already be complete.
func (e *Engine) Cancel(ctx context.Context, id string, children bool) error {
	if err := e.Store.Cancel(ctx, id, children); err != nil {
		return err
	}
	e.emit(Event{ID: id, State: "cancel_requested"})
	return nil
}
