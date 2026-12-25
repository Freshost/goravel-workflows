// Package facades exposes the engine from a Goravel application.
package facades

import (
	workflows "github.com/freshost/goravel-workflows"
	"github.com/goravel/framework/contracts/foundation"
)

func Workflow(app foundation.Application) (*workflows.Engine, error) { return workflows.Resolve(app) }
