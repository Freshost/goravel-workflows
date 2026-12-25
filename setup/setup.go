package main

import (
	"os"

	contracts "github.com/goravel/framework/contracts/packages"
	"github.com/goravel/framework/packages"
	"github.com/goravel/framework/packages/modify"
	"github.com/goravel/framework/support/path"

	workflows "github.com/freshost/goravel-workflows"
)

func main() {
	setup := packages.Setup(os.Args)
	configure(setup, setup.Paths().Module().Import())
}

func configure(setup contracts.Setup, importPath string) {
	module := "workflows " + importPath
	provider := "&workflows.ServiceProvider{}"
	target := path.Config("workflows.go")
	setup.Install(
		modify.RegisterProvider(module, provider),
		modify.WhenFileNotExists(target, modify.File(target).Overwrite(workflows.DefaultConfig)),
	).Uninstall(
		modify.UnregisterProvider(module, provider),
		modify.When(func(_ map[string]any) bool {
			content, err := os.ReadFile(target)
			return err == nil && string(content) == workflows.DefaultConfig
		}, modify.File(target).Remove()),
	).Execute()
}
