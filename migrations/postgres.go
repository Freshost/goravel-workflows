// Package migrations embeds the PostgreSQL workflow schema.
package migrations

import _ "embed"

//go:embed 001_workflows.sql
var PostgreSQL string
