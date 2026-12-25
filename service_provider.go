package workflows

import (
	"context"
	"errors"
	"fmt"
	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/console/command"
	"github.com/goravel/framework/contracts/foundation"
	"github.com/goravel/framework/contracts/queue"
)

const Binding = "freshost.workflows"

type ServiceProvider struct{}

func (*ServiceProvider) Relationship() binding.Relationship {
	return binding.Relationship{Bindings: []string{Binding}, Dependencies: []string{binding.Config, binding.Orm, binding.Queue}}
}

func (*ServiceProvider) Register(app foundation.Application) {
	app.Singleton(Binding, func(app foundation.Application) (any, error) {
		cfg := app.MakeConfig()
		conn := cfg.GetString("workflows.connection", cfg.GetString("queue.default"))
		name := cfg.GetString("workflows.queue", cfg.GetString("queue.connections."+conn+".queue", "default"))
		store := app.MakeOrm()
		if store == nil {
			return nil, errors.New("Goravel ORM required")
		}
		db, err := store.DB()
		if err != nil {
			return nil, err
		}
		e, err := New(db, app.MakeQueue(), conn, name)
		if err != nil {
			return nil, err
		}
		e.base = app.Context()
		e.Limit = cfg.GetInt("workflows.limit", 0)
		if e.Limit < 0 {
			return nil, errors.New("negative concurrency limit")
		}
		if cfg.GetBool("workflows.auto_migrate", false) {
			if err = e.Migrate(e.base); err != nil {
				return nil, err
			}
		}
		return e, nil
	})
}

func (*ServiceProvider) Boot(app foundation.Application) {
	app.Commands([]console.Command{
		&artisan{app, "workflows:migrate", "Create workflow tables on the default PostgreSQL connection"},
		&artisan{app, "workflows:dispatch", "Publish due workflows and advance schedules"},
	})
}
func (*ServiceProvider) Runners(app foundation.Application) []foundation.Runner { return nil }

func Resolve(app foundation.Application) (*Engine, error) {
	value, err := app.Make(Binding)
	if err != nil {
		return nil, err
	}
	e, ok := value.(*Engine)
	if !ok || e == nil {
		return nil, fmt.Errorf("invalid workflow binding %T", value)
	}
	return e, nil
}

type artisan struct {
	app                    foundation.Application
	signature, description string
}

func (a *artisan) Signature() string      { return a.signature }
func (a *artisan) Description() string    { return a.description }
func (a *artisan) Extend() command.Extend { return command.Extend{} }
func (a *artisan) Handle(ctx console.Context) error {
	e, err := Resolve(a.app)
	if err != nil {
		return err
	}
	if a.signature == "workflows:migrate" {
		return e.Migrate(ctx)
	}
	return e.RunDispatcher(ctx)
}

// Worker is the native Goravel worker. The application owns Run and Shutdown.
func (e *Engine) Worker() queue.Worker {
	return e.queues.Worker(queue.Args{Connection: e.connection, Queue: e.name, Tries: 1})
}

// WithContext binds worker job execution to a host lifecycle before startup.
func (e *Engine) WithContext(ctx context.Context) { e.base = ctx }
