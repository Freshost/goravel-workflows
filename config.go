package workflows

import (
	"github.com/goravel/framework/contracts/config"
	"github.com/goravel/framework/contracts/foundation"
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

func newEngine(app foundation.Application) (*Engine, error) {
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
	e, err := New(db, app.MakeQueue(), conn, name)
	if err != nil {
		return nil, err
	}
	if ctx := app.Context(); ctx != nil {
		e.WithContext(ctx)
	}
	e.Limit = cfg.GetInt("workflows.limit", 0)
	if e.Limit < 0 {
		return nil, ErrInvalidLimit
	}
	if cfg.GetBool("workflows.auto_migrate", false) {
		if err = e.Migrate(e.base); err != nil {
			return nil, err
		}
	}
	return e, nil
}
