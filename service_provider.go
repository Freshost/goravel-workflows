package workflows

import (
	"context"
	"fmt"

	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/foundation"
	"github.com/goravel/framework/contracts/queue"

	"github.com/freshost/goravel-workflows/commands"
)

const (
	Binding     = "freshost.workflows"
	PackageName = "github.com/freshost/goravel-workflows"
)

var App foundation.Application

type ServiceProvider struct{}

func (*ServiceProvider) Relationship() binding.Relationship {
	return binding.Relationship{Bindings: []string{Binding}, Dependencies: []string{binding.Config, binding.Orm, binding.Queue}}
}
func (*ServiceProvider) Register(app foundation.Application) {
	App = app
	app.Singleton(Binding, func(app foundation.Application) (any, error) { return newEngine(app) })
}

func (*ServiceProvider) Boot(app foundation.Application) {
	app.Publishes(PackageName, map[string]string{
		"setup/config/workflows.go": app.ConfigPath("workflows.go"),
	})
	run := func(fn func(*Engine, context.Context) error) func(console.Context) error {
		return func(ctx console.Context) error {
			e, err := Resolve(app)
			if err != nil {
				return err
			}
			return fn(e, ctx)
		}
	}
	app.Commands([]console.Command{
		commands.NewMigrate(run((*Engine).Migrate)),
		commands.NewDispatch(run((*Engine).RunDispatcher)),
	})
}

func Resolve(app foundation.Application) (*Engine, error) {
	if app == nil {
		return nil, ErrNotRegistered
	}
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

func (e *Engine) Worker() queue.Worker {
	return e.queues.Worker(queue.Args{Connection: e.connection, Queue: e.name, Tries: 1})
}

// WithContext binds worker job execution to a host lifecycle before startup.
func (e *Engine) WithContext(ctx context.Context) { e.base = ctx }
