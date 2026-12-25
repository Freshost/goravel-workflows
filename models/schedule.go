package models

import (
	"encoding/json"
	"time"
)

type Schedule struct {
	Name, Workflow, Expression, Zone string
	Input                            json.RawMessage
	Next                             time.Time
}

type Tick[T any] struct {
	Name          string
	ScheduledTime time.Time
	Input         T
}
