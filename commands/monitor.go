package commands

import (
	"encoding/json"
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
				ctx.Line("Workflow storage and queue registration OK")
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
