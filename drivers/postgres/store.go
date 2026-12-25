// Package postgres stores workflow runs, schedules, signals and leases in PostgreSQL.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/goravel/framework/contracts/database/orm"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/migrations"
	"github.com/freshost/goravel-workflows/models"
)

type Store struct {
	db   *sql.DB
	name string
}

func New(db *sql.DB, name string) *Store { return &Store{db, name} }

func (s *Store) QueueName() string { return s.name }

func (s *Store) Read(ctx context.Context, id, parent string) (string, []byte, error) {
	var status string
	var data []byte
	err := s.db.QueryRowContext(ctx, "SELECT status,output FROM gw_runs WHERE id=$1 AND ($2='' OR parent=$2)", id, parent).Scan(&status, &data)
	return status, data, err
}

func (s *Store) Create(ctx context.Context, req models.Request) error {
	return insert(ctx, s.db, params(req, nil))
}

func params(r models.Request, parent any) []any {
	return []any{r.ID, r.Workflow, r.Queue, r.Partition, r.Priority, string(r.Input), parent}
}

func (e *Store) Migrate(ctx context.Context) error {
	_, err := e.db.ExecContext(ctx, migrations.PostgreSQL)
	return err
}

// The run doubles as the transactional outbox row until terminal completion.
const insertRun = `INSERT INTO gw_runs(id,workflow,queue,partition_key,priority,input,parent)
 VALUES (?,?,?,?,?,?::jsonb,?)
 ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE
 (gw_runs.workflow,gw_runs.queue,gw_runs.partition_key,gw_runs.priority,gw_runs.input,gw_runs.parent)
 IS NOT DISTINCT FROM
 (excluded.workflow,excluded.queue,excluded.partition_key,excluded.priority,excluded.input,excluded.parent)`

func bindPostgres(s string) string {
	for i := 1; strings.Contains(s, "?"); i++ {
		s = strings.Replace(s, "?", fmt.Sprintf("$%d", i), 1)
	}
	return s
}

func (e *Store) CreateTx(tx orm.Query, a models.Request) error {
	if tx == nil || !tx.InTransaction() || !strings.EqualFold(tx.Driver(), "postgresql") && !strings.EqualFold(tx.Driver(), "postgres") {
		return errors.New("active PostgreSQL transaction required")
	}
	result, err := tx.Exec(insertRun, params(a, nil)...)
	if err != nil {
		return err
	}
	if result.RowsAffected != 1 {
		return contracts.ErrConflict
	}
	return nil
}

type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func insert(ctx context.Context, db executor, a []any) error {
	res, err := db.ExecContext(ctx, bindPostgres(insertRun), a...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return contracts.ErrConflict
	}
	return err
}
