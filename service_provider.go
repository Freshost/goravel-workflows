package workflows

import (
	"context"
	"fmt"

	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/foundation"

	"github.com/freshost/goravel-workflows/commands"
	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/services/workflow"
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
	app.Singleton(Binding, func(app foundation.Application) (any, error) { return NewWorkflow(app) })
}

func (*ServiceProvider) Boot(app foundation.Application) {
	app.Publishes(PackageName, map[string]string{
		"config/workflows.go": app.ConfigPath("workflows.go"),
	})
	run := func(fn func(*workflow.Engine, context.Context) error) func(console.Context) error {
		return func(ctx console.Context) error {
			e, err := Resolve(app)
			if err != nil {
				return err
			}
			return fn(e, ctx)
		}
	}
	ops := commands.Operations(func() (contracts.Operations, error) {
		e, err := Resolve(app)
		if err != nil {
			return nil, err
		}
		store, ok := e.Store.(contracts.Operations)
		if !ok {
			return nil, fmt.Errorf("workflow store %T does not support administration", e.Store)
		}
		return store, nil
	})
	ops = append(ops, commands.Monitor(func() (contracts.Monitor, error) { return Resolve(app) })...)
	app.Commands(append(ops,
		&commands.MakeWorkflow{Directory: app.BasePath("app", "workflows")},
		commands.NewMigrate(run((*workflow.Engine).Migrate)),
		commands.NewDispatch(run((*workflow.Engine).RunDispatcher)),
	))
}

func Resolve(app foundation.Application) (*workflow.Engine, error) {
	if app == nil {
		return nil, ErrNotRegistered
	}
	value, err := app.Make(Binding)
	if err != nil {
		return nil, err
	}
	e, ok := value.(*workflow.Engine)
	if !ok || e == nil {
		return nil, fmt.Errorf("invalid workflow binding %T", value)
	}
	return e, nil
}
