package workflows

import (
	"testing"

	"github.com/goravel/framework/config"
	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/foundation"
	"github.com/stretchr/testify/require"
)

func TestServiceProvider(t *testing.T) {
	orm, queue, _ := fixture(t)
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
	p := &ServiceProvider{}
	p.Register(app)
	p.Boot(app)
	e, err := Resolve(app)
	require.NoError(t, err)
	require.Equal(t, "database", e.connection)
	require.Equal(t, "tasks", e.QueueName())
	require.Equal(t, 4, e.Limit)
	cfg.Add("workflows.connection", "nats")
	cfg.Add("queue.connections.nats.queue", "other")
	conn, name := queueConfig(cfg)
	require.Equal(t, "nats", conn)
	require.Equal(t, "other", name)
}
