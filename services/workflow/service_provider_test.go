package workflow_test

import (
	"testing"

	"github.com/goravel/framework/config"
	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/foundation"
	"github.com/stretchr/testify/require"

	workflows "github.com/freshost/goravel-workflows"
	"github.com/freshost/goravel-workflows/services/workflow"
)

func TestServiceProvider(t *testing.T) {
	orm, queue, _ := workflow.Fixture(t)
	app := foundation.NewApplication()
	cfg := config.NewApplication("")
	cfg.Add("queue.default", "database")
	cfg.Add("queue.connections.database.queue", "tasks")
	cfg.Add("workflows.connection", "")
	cfg.Add("workflows.queue", "")
	cfg.Add("workflows.auto_migrate", true)
	cfg.Add("workflows.limit", 4)
	app.Instance(binding.Config, cfg)
	app.Instance(binding.Orm, orm)
	app.Instance(binding.Queue, queue)
	p := &workflows.ServiceProvider{}
	p.Register(app)
	p.Boot(app)
	e, err := workflows.Resolve(app)
	require.NoError(t, err)
	require.NoError(t, e.Dispatch(t.Context()))
	require.Equal(t, "tasks", e.QueueName())
	require.Equal(t, 4, e.Limit)
	cfg.Add("workflows.connection", "nats")
	cfg.Add("queue.connections.nats.queue", "other")
	other, err := workflows.NewWorkflow(app)
	require.NoError(t, err)
	require.Equal(t, "other", other.QueueName())
}
