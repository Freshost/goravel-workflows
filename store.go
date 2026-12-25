package workflows

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
)

type (
	Store    = contracts.Store
	Lease    = contracts.Lease
	Options  = contracts.Options
	Claim    = contracts.Claim
	Request  = contracts.Request
	Schedule = contracts.Schedule
)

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
	return insert(ctx, s.db, params(req, nil))
}
func params(r Request, parent any) []any {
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
