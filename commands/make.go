package commands

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"github.com/goravel/framework/contracts/console"
	"github.com/goravel/framework/contracts/console/command"
	"github.com/goravel/framework/support/str"
)

type MakeWorkflow struct{ Directory string }

func (*MakeWorkflow) Signature() string { return "make:workflow" }
func (*MakeWorkflow) Description() string {
	return "Create a versioned workflow definition and registration function"
}
func (*MakeWorkflow) Extend() command.Extend {
	return command.Extend{Category: "make", ArgsUsage: "Name"}
}
func (m *MakeWorkflow) Handle(ctx console.Context) error {
	name := ctx.Argument(0)
	if len(ctx.Arguments()) != 1 || !regexp.MustCompile("^[A-Z][A-Za-z0-9]*$").MatchString(name) {
		return errors.New("expected one exported workflow name such as ReviewDocument")
	}
	slug := str.Of(name).Snake().String()
	if err := os.MkdirAll(m.Directory, 0755); err != nil {
		return err
	}
	path := filepath.Join(m.Directory, slug+"_workflow.go")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, workflowTemplate, name, slug)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	ctx.Line("Created " + path)
	return nil
}

const workflowTemplate = `package workflows

import (
	"errors"

	"github.com/freshost/goravel-workflows/services/workflow"
)

var %[1]s = workflow.Definition[string, bool]{Name: "%[2]s.v1"}

func Register%[1]s(e *workflow.Engine) error {
	return %[1]s.Register(e, func(c *workflow.Context, input string) (bool, error) {
		// Replace this error with the workflow steps before registering the handler.
		return false, errors.New("workflow not implemented")
	})
}
`
