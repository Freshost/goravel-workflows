package models

import "time"

// Run omits inputs, outputs, signal contents and step values.
type Run struct {
	ID, Workflow, Status, FailureCode string
	Generation                        int64
	Due                               time.Time
	FinishedAt, PrunedAt              *time.Time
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

// QueueStatus excludes sleeping timers from the age of pending work.
type QueueStatus struct {
	Paused                                         bool
	Queue, Connection, Driver, Store               string
	Ready, Running, Waiting, Failed, ExpiredLeases int64
	OldestPendingSeconds                           int64
}
