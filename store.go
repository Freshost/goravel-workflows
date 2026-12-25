package workflows

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
)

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

type PostgresStore struct {
	db   *sql.DB
	name string
}
type pgLease struct {
	db  *sql.DB
	id  string
	gen int64
}

func NewPostgresStore(db *sql.DB, name string) *PostgresStore { return &PostgresStore{db, name} }
func (s *PostgresStore) QueueName() string                    { return s.name }

func (s *PostgresStore) Read(ctx context.Context, id, parent string) (string, []byte, error) {
	var status string
	var data []byte
	err := s.db.QueryRowContext(ctx, "SELECT status,output FROM gw_runs WHERE id=$1 AND ($2='' OR parent=$2)", id, parent).Scan(&status, &data)
	return status, data, err
}

func (s *PostgresStore) Create(ctx context.Context, req Request) error {
	return insert(ctx, s.db, req.params(nil))
}
func (r Request) params(parent any) []any {
	return []any{r.ID, r.Workflow, r.Queue, r.Partition, r.Priority, string(r.Input), parent}
}
func (l *pgLease) Renew(ctx context.Context, d time.Duration) error {
	return l.update(ctx, "lease_until=clock_timestamp()+$3*interval '1 millisecond'", d.Milliseconds())
}
func (l *pgLease) Checkpoint(ctx context.Context, data []byte) error {
	return l.update(ctx, "journal=$3::jsonb", string(data))
}
func (l *pgLease) Finish(ctx context.Context, data []byte, success bool) error {
	if !success {
		return l.update(ctx, "status='failed',lease_until=NULL")
	}
	return l.update(ctx, "status='completed',output=$3::jsonb,lease_until=NULL", string(data))
}
