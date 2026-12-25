// Package contracts defines the durable state boundary for workflow drivers.
package contracts

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
)

type Options struct {
	ID, Queue, Partition string
	Priority             int64
}
type Schedule struct {
	Name, Workflow, Expression, Zone string
	Input                            json.RawMessage
	Next                             time.Time
}

// Store is scoped to one delivery queue. Implementations must serialize claims,
// fence expired leases and persist a pending wake-up with each new run.
type Store interface {
	QueueName() string
	Migrate(context.Context) error
	Create(context.Context, Request) error
	CreateTx(orm.Query, Request) error
	Due(context.Context) ([]string, error)
	Claim(context.Context, string, int, time.Duration) (*Claim, error)
	Read(ctx context.Context, id, parent string) (string, []byte, error)
	Signal(ctx context.Context, id, topic, key string, value any) error
	Cancel(ctx context.Context, id string, children bool) error
	Schedule(context.Context, Schedule) error
	Schedules(context.Context, string) ([]Schedule, error)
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
	Child(context.Context, Request) error
}

type Request struct {
	Options
	Workflow string
	Input    json.RawMessage
}
type Claim struct {
	Lease
	Workflow       string
	Input, Journal []byte
}

var ErrConflict = errors.New("workflow identity reused with different parameters")

var ErrLostLease = errors.New("workflow lease lost")

type Tick[T any] struct {
	Name          string
	ScheduledTime time.Time
	Input         T
}

func NewRequest(name, defaultQueue string, in any, o Options) (Request, error) {
	if o.ID == "" || name == "" {
		return Request{}, errors.New("workflow name and ID required")
	}
	if o.Queue == "" {
		o.Queue = defaultQueue
	}
	raw, err := json.Marshal(in)
	return Request{o, name, raw}, err
}
