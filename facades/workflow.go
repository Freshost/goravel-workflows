// Package facades exposes the engine from a Goravel application.
package facades

import (
	workflows "github.com/freshost/goravel-workflows"
	"github.com/freshost/goravel-workflows/services/workflow"
)

func Workflow() (*workflow.Engine, error) { return workflows.Resolve(workflows.App) }
