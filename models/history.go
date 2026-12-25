package models

import "time"

// Run omits inputs, outputs, signal contents and step values.
type Run struct {
	ID, Workflow, Status string
	Generation           int64
	Due                  time.Time
	FinishedAt, PrunedAt *time.Time
}

type StepInfo struct {
	Key, Kind, Failure string
	Attempts           int
	Until              time.Time
	Completed          bool
}

type History struct {
	Run
	Steps []StepInfo
}
