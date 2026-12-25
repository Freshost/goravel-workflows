// Package contracts defines the durable state boundary for workflow drivers.
package contracts

import (
	"context"
	"errors"
	"time"

	"github.com/goravel/framework/contracts/database/orm"

	"github.com/freshost/goravel-workflows/models"
)

// Full batches let the dispatcher continue draining a backlog in the same tick.
const (
	DueBatchSize   = 64
	PruneBatchSize = 500
)

// Store is scoped to one delivery queue. Implementations must serialize claims,
// fence expired leases and persist a pending wake-up with each new run.
type Store interface {
	QueueName() string
	Migrate(context.Context) error
	Create(context.Context, models.Request) error
	CreateTx(orm.Query, models.Request) error
	Due(context.Context) ([]string, error)
	Claim(context.Context, string, int, time.Duration) (*Claim, error)
	Read(ctx context.Context, id, parent string) (string, []byte, error)
	Signal(ctx context.Context, id, topic, key string, value any) error
	Cancel(ctx context.Context, id string, children bool) error
	Schedule(context.Context, models.Schedule) error
	Schedules(context.Context, string) ([]models.Schedule, error)
	Unschedule(context.Context, string) error
}

// Lease operations must reject a stale generation. Suspend rechecks signals
// atomically with the state transition, including signals arriving mid-step.
type Lease interface {
	Renew(context.Context, time.Duration) error
	Checkpoint(context.Context, []byte) error
	Finish(context.Context, []byte, bool) error
	Suspend(context.Context, time.Time, string, int64) error
	Receive(context.Context, string, int64, time.Time) (int64, []byte, error)
	Child(context.Context, models.Request) error
}

type Claim struct {
	Lease
	Workflow       string
	Input, Journal []byte
}

var ErrConflict = errors.New("workflow identity reused with different parameters")

var ErrLostLease = errors.New("workflow lease lost")

// ErrInvalidPayload means the store permanently rejected the checkpoint or
// result without applying it. The engine may still fail the active lease.
var ErrInvalidPayload = errors.New("workflow payload cannot be stored")

// Operations is optional for stores without Artisan administration.
type Operations interface {
	List(context.Context, int) ([]models.Run, error)
	Show(context.Context, string) (models.History, error)
	Retry(context.Context, string) error
	Prune(context.Context, time.Time) (int64, error)
	Cancel(context.Context, string, bool) error
}

// TimedReader reads the terminal timestamp in the same snapshot as the result.
type TimedReader interface {
	ReadWithFinishTime(ctx context.Context, id, parent string) (string, []byte, *time.Time, error)
}

// ChildWaiter allows stores to wake a parent on child termination or timeout.
type ChildWaiter interface {
	SuspendChild(ctx context.Context, id string, deadline time.Time) error
}

// FailureRecorder atomically records an engine-defined failure category.
type FailureRecorder interface {
	Fail(ctx context.Context, code string) error
}

// Monitor returns a queue-scoped snapshot without consuming a job.
type Monitor interface {
	Snapshot(context.Context) (models.QueueStatus, error)
}

// BrokerHealth is an optional non-consuming check on a queue driver.
type BrokerHealth interface {
	CheckQueue(context.Context, string) error
}

// QueueControl manages a queue across all processes sharing the store.
type QueueControl interface {
	SetPaused(context.Context, bool) error
	RetryAll(ctx context.Context, workflow string) (int64, error)
}

// DefinitionWaiter persists a diagnostic while another worker version is needed.
type DefinitionWaiter interface {
	WaitForDefinition(context.Context, time.Time) error
}
