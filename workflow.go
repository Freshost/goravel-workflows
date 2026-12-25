// Package workflows integrates the workflow engine with Goravel.
package workflows

import (
	"context"
	_ "embed"
	"errors"

	"github.com/goravel/framework/contracts/config"
	"github.com/goravel/framework/contracts/foundation"

	"github.com/freshost/goravel-workflows/services/workflow"
)

// DefaultConfig is installed into the host application by Artisan.
//
//go:embed config/workflows.go
var DefaultConfig string

var (
	ErrNotRegistered = errors.New("register the workflows service provider first")
	ErrMissingORM    = errors.New("Goravel ORM required")
	ErrInvalidLimit  = errors.New("negative concurrency limit")
)

func queueConfig(cfg config.Config) (string, string) {
	connection := cfg.GetString("workflows.connection")
	if connection == "" {
		connection = cfg.GetString("queue.default")
	}
	name := cfg.GetString("workflows.queue")
	if name == "" {
		name = cfg.GetString("queue.connections."+connection+".queue", "default")
	}
	return connection, name
}

// NewWorkflow creates a fresh engine for a worker with its own handler lifecycle.
func NewWorkflow(app foundation.Application) (*workflow.Engine, error) {
	cfg := app.MakeConfig()
	conn, name := queueConfig(cfg)
	store := app.MakeOrm()
	if store == nil {
		return nil, ErrMissingORM
	}
	e, err := workflow.New(store, app.MakeQueue(), conn, name)
	if err != nil {
		return nil, err
	}
	ctx := app.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	e.WithContext(ctx)
	e.RetentionDays = cfg.GetInt("workflows.retention_days", 0)
	if e.RetentionDays < 0 || e.RetentionDays > 36500 {
		return nil, errors.New("workflow retention must be between 0 and 36500 days")
	}
	e.Limit = cfg.GetInt("workflows.limit", 0)
	if e.Limit < 0 {
		return nil, ErrInvalidLimit
	}
	if cfg.GetBool("workflows.auto_migrate", false) {
		if err = e.Migrate(ctx); err != nil {
			return nil, err
		}
	}
	return e, nil
}
