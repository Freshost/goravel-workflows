// Package approval connects a Goravel application to a dedicated approval worker.
package approval

import (
	"context"
	"errors"
	"time"

	"github.com/goravel/framework/contracts/foundation"

	workflows "github.com/freshost/goravel-workflows"
	"github.com/freshost/goravel-workflows/models"
	"github.com/freshost/goravel-workflows/services/workflow"
)

var review = workflow.Definition[string, bool]{Name: "review.v1"}

func Start(ctx context.Context, e *workflow.Engine, id, document string) (workflow.Handle[bool], error) {
	return review.Start(ctx, e, document, models.Options{ID: id})
}

func Answer(ctx context.Context, e *workflow.Engine, id, responseID string, approved bool) error {
	return e.Signal(ctx, id, "answer", responseID, approved)
}

// Serve runs alongside a separate workflows:dispatch process.
// The publisher must deduplicate requests by the supplied operation ID.
func Serve(ctx context.Context, app foundation.Application, publish func(ctx context.Context, document, operationID string) error) error {
	e, err := workflows.NewWorkflow(app)
	if err != nil {
		return err
	}
	e.WithContext(ctx)
	err = review.Register(e, func(c *workflow.Context, document string) (bool, error) {
		approved, err := workflow.WaitForSignal[bool](c, "approval", "answer", 24*time.Hour)
		if err != nil || !approved {
			return false, err
		}
		return workflow.Step(c, "publish", workflow.Retry{MaxRetries: 3}, func(ctx context.Context) (bool, error) {
			err := publish(ctx, document, c.ID+"/publish")
			return err == nil, err
		})
	})
	if err != nil {
		return err
	}
	worker := e.Worker()
	done := make(chan error, 1)
	go func() { done <- worker.Run() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return errors.Join(worker.Shutdown(), <-done)
	}
}
