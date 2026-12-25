// Package postgres stores workflow runs, schedules, signals and leases in PostgreSQL.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	frameworkerrors "github.com/goravel/framework/errors"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/migrations"
	"github.com/freshost/goravel-workflows/models"
)

type Store struct {
	db   orm.Orm
	name string
}

func New(db orm.Orm, name string) *Store { return &Store{db, name} }

func (s *Store) QueueName() string { return s.name }

// Preserve the Store contract for missing runs and empty inboxes.
func findOne(q orm.Query, dest any) error {
	err := q.Limit(1).FindOrFail(dest)
	if errors.Is(err, frameworkerrors.OrmRecordNotFound) {
		return sql.ErrNoRows
	}
	return err
}

func (s *Store) Read(ctx context.Context, id, parent string) (string, []byte, error) {
	state, data, _, err := s.ReadWithFinishTime(ctx, id, parent)
	return state, data, err
}

func (s *Store) ReadWithFinishTime(ctx context.Context, id, parent string) (string, []byte, *time.Time, error) {
	q := s.db.WithContext(ctx).Query().Table("gw_runs").Select("status", "output", "finished_at").Where("queue", s.name).Where("id", id)
	if parent != "" {
		q = q.Where("parent", parent)
	}
	var row struct {
		Status     string
		Output     []byte
		FinishedAt *time.Time
	}
	err := findOne(q, &row)
	return row.Status, row.Output, row.FinishedAt, err
}

func (s *Store) Create(ctx context.Context, req models.Request) error {
	if req.Queue != s.name {
		return contracts.ErrConflict
	}
	return insert(s.db.WithContext(ctx).Query(), req, nil)
}

func (s *Store) Migrate(ctx context.Context) error {
	return migrations.Apply(ctx, s.db)
}

func (s *Store) CreateTx(tx orm.Query, req models.Request) error {
	if tx == nil || !tx.InTransaction() || !strings.EqualFold(tx.Driver(), "postgresql") && !strings.EqualFold(tx.Driver(), "postgres") {
		return errors.New("active PostgreSQL transaction required")
	}
	if req.Queue != s.name {
		return contracts.ErrConflict
	}
	return insert(tx, req, nil)
}

// Only an identical request may reuse a run ID. Compare and insert atomically.
func insert(q orm.Query, r models.Request, parent any) error {
	result, err := q.Exec(`INSERT INTO gw_runs(id,workflow,queue,partition_key,priority,input,parent)
 VALUES (?,?,?,?,?,?::jsonb,?)
 ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE
 (gw_runs.workflow,gw_runs.queue,gw_runs.partition_key,gw_runs.priority,gw_runs.input,gw_runs.parent)
 IS NOT DISTINCT FROM
 (excluded.workflow,excluded.queue,excluded.partition_key,excluded.priority,excluded.input,excluded.parent)`,
		r.ID, r.Workflow, r.Queue, r.Partition, r.Priority, string(r.Input), parent)
	if err != nil {
		return err
	}
	if result.RowsAffected != 1 {
		return contracts.ErrConflict
	}
	return nil
}
