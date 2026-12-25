package workflow

import (
	"context"
	"errors"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

// Snapshot checks local job registration, queue resolution and durable queue state.
func (e *Engine) Snapshot(ctx context.Context) (models.QueueStatus, error) {
	monitor, ok := e.Store.(contracts.Monitor)
	if !ok {
		return models.QueueStatus{}, errors.New("workflow store does not support monitoring")
	}
	driver, err := e.queues.Connection(e.connection)
	if err != nil {
		return models.QueueStatus{}, err
	}
	if _, err = e.queues.GetJob(wake{e}.Signature()); err != nil {
		return models.QueueStatus{}, err
	}
	status, err := monitor.Snapshot(ctx)
	status.Queue = e.name
	status.Connection = e.connection
	status.Driver = driver.Driver()
	return status, err
}
