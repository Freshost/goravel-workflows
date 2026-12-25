package config

import "github.com/goravel/framework/facades"

func init() {
	config := facades.Config()
	config.Add("workflows", map[string]any{
		// Empty values inherit the connection and queue selected in config/queue.go.
		"connection":     config.Env("WORKFLOW_QUEUE_CONNECTION", ""),
		"queue":          config.Env("WORKFLOW_QUEUE", ""),
		"limit":          config.Env("WORKFLOW_CONCURRENCY", 0),
		"retention_days": config.Env("WORKFLOW_RETENTION_DAYS", 0),
		"auto_migrate":   config.Env("WORKFLOW_AUTO_MIGRATE", false),
	})
}
