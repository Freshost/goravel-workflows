// Package facades exposes the engine from a Goravel application.
package facades

import workflows "github.com/freshost/goravel-workflows"

func Workflow() (*workflows.Engine, error) { return workflows.Resolve(workflows.App) }
