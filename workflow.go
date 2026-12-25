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
	db, err := store.DB()
	if err != nil {
		return nil, err
	}
	e, err := workflow.New(db, app.MakeQueue(), conn, name)
	if err != nil {
		return nil, err
	}
	ctx := app.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	e.WithContext(ctx)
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
