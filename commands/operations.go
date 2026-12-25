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
		operation("retry", "Requeue failed roots and retain successful steps", resolve,
			&command.StringFlag{Name: "id", Usage: "Workflow run ID"},
			&command.BoolFlag{Name: "all", Usage: "Retry every eligible failed root in this queue"},
			&command.StringFlag{Name: "workflow", Usage: "Exact definition name for --all"}),
		operation("pause", "Stop new claims in this queue", resolve),
		operation("resume", "Allow new claims in this queue", resolve),
		operation("cancel", "Cancel a run and its descendants", resolve, id),
		operation("prune", "Compact up to 500 completed or cancelled histories", resolve, &command.IntFlag{Name: "days", Required: true, Usage: "Days of terminal history to retain"}),
	}
}

func operation(name, description string, resolve func() (contracts.Operations, error), flags ...command.Flag) *Command {
	return &Command{signature: "workflows:" + name, description: description, flags: flags, run: func(ctx console.Context) error {
		store, err := resolve()
		if err != nil {
			return err
		}
		var value any
		switch name {
		case "pause", "resume":
			control, ok := store.(contracts.QueueControl)
			if !ok {
				return errors.New("store does not support queue control")
			}
			return control.SetPaused(ctx, name == "pause")
		case "retry":
			id, all, workflow := ctx.Option("id"), ctx.OptionBool("all"), ctx.Option("workflow")
			if all == (id != "") || (!all && workflow != "") {
				return errors.New("use --id or --all with an optional --workflow filter")
			}
			if all {
				if cmd := ctx.Instance(); cmd != nil && workflow == "" && cmd.IsSet("workflow") {
					return errors.New("empty workflow filter")
				}
				control, ok := store.(contracts.QueueControl)
				if !ok {
					return errors.New("store does not support bulk retry")
				}
				count, err := control.RetryAll(ctx, workflow)
				if err != nil {
					return err
				}
				ctx.Line(fmt.Sprintf("Requeued %d failed roots", count))
				return nil
			}
			if err = store.Retry(ctx, id); err == nil {
				value, err = store.Show(ctx, id)
			}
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
