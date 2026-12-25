package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/goravel/framework/contracts/console"
)

func Monitor(resolve func() (contracts.Monitor, error)) []console.Command {
	inspect := func(health bool) func(console.Context) error {
		return func(ctx console.Context) error {
			monitor, err := resolve()
			if err != nil {
				return err
			}
			status, err := monitor.Snapshot(ctx)
			if err != nil {
				return err
			}
			if health {
				if status.ExpiredLeases > 0 {
					return fmt.Errorf("%d expired workflow leases", status.ExpiredLeases)
				}
				message := "Workflow storage and queue registration OK. Broker probe unavailable."
				if checker, ok := monitor.(interface {
					CheckBroker(context.Context) (bool, error)
				}); ok {
					checked, err := checker.CheckBroker(ctx)
					if err != nil {
						return errors.New("workflow broker probe failed")
					}
					if checked {
						message = "Workflow storage, queue registration and broker probe OK"
					}
				}
				ctx.Line(message)
				return nil
			}
			data, err := json.MarshalIndent(status, "", "  ")
			if err != nil {
				return err
			}
			ctx.Line(string(data))
			return nil
		}
	}
	return []console.Command{
		&Command{signature: "workflows:status", description: "Inspect workflow queue counts and pending age", run: inspect(false)},
		&Command{signature: "workflows:health", description: "Check workflow storage, queue registration and expired leases", run: inspect(true)},
	}
}
