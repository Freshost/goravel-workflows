package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/goravel/framework/packages"
	"github.com/goravel/framework/support"
	"github.com/stretchr/testify/require"

	workflows "github.com/freshost/goravel-workflows"
)

func TestPackageLifecycle(t *testing.T) {
	old := support.RelativePath
	t.Cleanup(func() { support.RelativePath = old })
	root := t.TempDir()
	support.RelativePath = root
	bootstrap := filepath.Join(root, "bootstrap")
	require.NoError(t, os.MkdirAll(bootstrap, 0755))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "config"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(bootstrap, "app.go"), []byte(`package bootstrap
import "github.com/goravel/framework/foundation"
func Boot(){foundation.Setup().WithProviders(Providers).Create()}
`), 0644))
	providers := filepath.Join(bootstrap, "providers.go")
	require.NoError(t, os.WriteFile(providers, []byte(`package bootstrap
import "github.com/goravel/framework/contracts/foundation"
func Providers() []foundation.ServiceProvider{return []foundation.ServiceProvider{}}
`), 0644))
	target := filepath.Join(root, "config", "workflows.go")
	read := func(name string) string { b, err := os.ReadFile(name); require.NoError(t, err); return string(b) }
	run := func(action string) {
		configure(packages.Setup([]string{action, "--main-path=example"}), "github.com/freshost/goravel-workflows")
	}
	run("install")
	require.Equal(t, workflows.DefaultConfig, read(target))
	require.Contains(t, read(providers), `workflows "github.com/freshost/goravel-workflows"`)
	run("uninstall")
	_, err := os.Stat(target)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NotContains(t, read(providers), "goravel-workflows")
	custom := workflows.DefaultConfig + "\n// Application settings\n"
	require.NoError(t, os.WriteFile(target, []byte(custom), 0644))
	run("install")
	run("install")
	require.Equal(t, 1, strings.Count(read(providers), "&workflows.ServiceProvider{}"))
	run("uninstall")
	require.Equal(t, custom, read(target))
}
