package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

// Snapshot checks local job registration, queue resolution and durable queue state.
func (e *Engine) Snapshot(ctx context.Context) (models.QueueStatus, error) {
	if e.queues == nil {
		return models.QueueStatus{}, ErrFakeUnsupported
	}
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

// CheckBroker uses a host probe or a driver implementing BrokerHealth.
func (e *Engine) CheckBroker(ctx context.Context) (bool, error) {
	if e.queues == nil {
		return false, ErrFakeUnsupported
	}
	probe := e.BrokerHealth
	if probe == nil {
		driver, err := e.queues.Connection(e.connection)
		if err != nil {
			return false, err
		}
		supported, ok := driver.(contracts.BrokerHealth)
		if !ok {
			return false, nil
		}
		probe = supported.CheckQueue
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return true, probe(ctx, e.name)
}
