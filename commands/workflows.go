package commands

import (
	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/console/command"
)

type Command struct {
	signature, description string
	flags                  []command.Flag
	run                    func(console.Context) error
}

func NewMigrate(run func(console.Context) error) *Command {
	return &Command{"workflows:migrate", "Create workflow tables on the default PostgreSQL connection", nil, run}
}

func NewDispatch(run func(console.Context) error) *Command {
	return &Command{"workflows:dispatch", "Publish due workflows and advance schedules", nil, run}
}

func (c *Command) Signature() string { return c.signature }

func (c *Command) Description() string { return c.description }

func (c *Command) Extend() command.Extend {
	return command.Extend{Category: "workflows", Flags: c.flags}
}

func (c *Command) Handle(ctx console.Context) error { return c.run(ctx) }
