package main

import (
	_ "embed"
	"os"

	"github.com/goravel/framework/packages"
	"github.com/goravel/framework/packages/modify"
	"github.com/goravel/framework/support/path"
)

//go:embed config/workflows.go
var config string

func main() {
	setup := packages.Setup(os.Args)
	module := "workflows " + setup.Paths().Module().Import()
	provider := "&workflows.ServiceProvider{}"
	target := path.Config("workflows.go")
	setup.Install(
		modify.RegisterProvider(module, provider),
		modify.WhenFileNotExists(target, modify.File(target).Overwrite(config)),
	).Uninstall(
		modify.UnregisterProvider(module, provider),
		modify.When(func(_ map[string]any) bool {
			content, err := os.ReadFile(target)
			return err == nil && string(content) == config
		}, modify.File(target).Remove()),
	).Execute()
}
