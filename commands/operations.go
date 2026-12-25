package commands

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/console/command"

	"github.com/freshost/goravel-workflows/contracts"
)

func Operations(resolve func() (contracts.Operations, error)) []console.Command {
	id := &command.StringFlag{Name: "id", Required: true, Usage: "Workflow run ID"}
	return []console.Command{
		operation("list", "List recent workflow runs", resolve, &command.IntFlag{Name: "limit", Value: 25, Usage: "Maximum runs (1-1000)"}),
		operation("show", "Show a workflow run and its steps", resolve, id),
		operation("retry", "Requeue a failed root and retain successful steps", resolve, id),
		operation("cancel", "Cancel a run and its descendants", resolve, id),
		operation("prune", "Compact up to 500 completed or cancelled histories", resolve, &command.IntFlag{Name: "days", Required: true, Usage: "Days of terminal history to retain"}),
	}
}

func operation(name, description string, resolve func() (contracts.Operations, error), flag command.Flag) *Command {
	return &Command{signature: "workflows:" + name, description: description, flags: []command.Flag{flag}, run: func(ctx console.Context) error {
		store, err := resolve()
		if err != nil {
			return err
		}
		var value any
		switch name {
		case "list":
			value, err = store.List(ctx, ctx.OptionInt("limit"))
		case "prune":
			days := ctx.OptionInt("days")
			if days < 1 || days > 36500 {
				return errors.New("days must be between 1 and 36500")
			}
			count, err := store.Prune(ctx, time.Now().UTC().AddDate(0, 0, -days))
			if err != nil {
				return err
			}
			ctx.Line(fmt.Sprintf("Compacted %d histories", count))
			return nil
		default:
			id := ctx.Option("id")
			if id == "" {
				return errors.New("run ID required")
			}
			if name == "retry" {
				err = store.Retry(ctx, id)
			}
			if name == "cancel" {
				err = store.Cancel(ctx, id, true)
			}
			if err == nil {
				value, err = store.Show(ctx, id)
			}
		}
		if err != nil {
			return err
		}
		data, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return err
		}
		ctx.Line(string(data))
		return nil
	}}
}
