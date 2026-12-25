// Package workflows runs replayable Go handlers over Goravel queues.
package workflows

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	"github.com/goravel/framework/contracts/queue"
)

//go:embed schema.sql
var schema string

var (
	ErrConflict  = errors.New("workflow identity reused with different parameters")
	ErrFailed    = errors.New("workflow failed")
	ErrCancelled = errors.New("workflow cancelled")
	ErrLostLease = errors.New("workflow lease lost")
)

type Options struct {
	ID, Queue, Partition string
	Priority             int64
}
type Definition[I, O any] struct{ Name string }
type Handle[O any] struct {
	ID     string
	engine *Engine
}
type handler func(*Context, json.RawMessage) (any, error)

// Configure limits before serving. Limits apply across all workers of this queue.
type Engine struct {
	base context.Context
	Store
	queues           queue.Queue
	connection, name string
	handlers         map[string]handler
	Limit            int
	lease            time.Duration
}

func New(db *sql.DB, queues queue.Queue, connection, name string) (*Engine, error) {
	if db == nil {
		return nil, errors.New("database required")
	}
	return NewWithStore(NewPostgresStore(db, name), queues, connection)
}

func NewWithStore(store Store, queues queue.Queue, connection string) (*Engine, error) {
	if store == nil || queues == nil || connection == "" || store.QueueName() == "" {
		return nil, errors.New("database, queue, connection and queue name required")
	}
	name := store.QueueName()
	driver, err := queues.Connection(connection)
	if err != nil {
		return nil, err
	}
	if driver.Driver() == queue.DriverSync {
		return nil, errors.New("workflows require an asynchronous queue")
	}
	e := &Engine{base: context.Background(), Store: store, queues: queues, connection: connection, name: name, handlers: make(map[string]handler), lease: 30 * time.Second}
	queues.Register([]queue.Job{wake{e}})
	return e, nil
}

func (e *PostgresStore) Migrate(ctx context.Context) error {
	_, err := e.db.ExecContext(ctx, schema)
	return err
}

// Register is called once per versioned definition before consuming jobs.
func (d Definition[I, O]) Register(e *Engine, fn func(*Context, I) (O, error)) error {
	if d.Name == "" || e.handlers[d.Name] != nil || fn == nil {
		return errors.New("empty or duplicate workflow registration")
	}
	e.handlers[d.Name] = func(c *Context, b json.RawMessage) (any, error) {
		var in I
		if err := json.Unmarshal(b, &in); err != nil {
			return nil, err
		}
		return fn(c, in)
	}
	return nil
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

func request(name, defaultQueue string, in any, o Options) (Request, error) {
	if o.ID == "" || name == "" {
		return Request{}, errors.New("workflow name and ID required")
	}
	if o.Queue == "" {
		o.Queue = defaultQueue
	}
	raw, err := json.Marshal(in)
	return Request{o, name, raw}, err
}

func (d Definition[I, O]) Start(ctx context.Context, e *Engine, in I, o Options) (Handle[O], error) {
	a, err := request(d.Name, e.name, in, o)
	if err == nil {
		err = e.Create(ctx, a)
	}
	if err != nil {
		return Handle[O]{}, err
	}
	return Lookup[O](e, o.ID), nil
}

func (d Definition[I, O]) EnqueueInTransaction(e *Engine, tx orm.Query, in I, o Options) (Handle[O], error) {
	a, err := request(d.Name, e.name, in, o)
	if err != nil {
		return Handle[O]{}, err
	}
	if err = e.CreateTx(tx, a); err != nil {
		return Handle[O]{}, err
	}
	return Lookup[O](e, o.ID), nil
}

func (e *PostgresStore) CreateTx(tx orm.Query, a Request) error {
	if tx == nil || !tx.InTransaction() || !strings.EqualFold(tx.Driver(), "postgresql") && !strings.EqualFold(tx.Driver(), "postgres") {
		return errors.New("active PostgreSQL transaction required")
	}
	result, err := tx.Exec(insertRun, a.params(nil)...)
	if err != nil {
		return err
	}
	if result.RowsAffected != 1 {
		return ErrConflict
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
		return ErrConflict
	}
	return err
}

func Lookup[O any](e *Engine, id string) Handle[O] { return Handle[O]{id, e} }
func (e *Engine) Status(ctx context.Context, id string) (string, error) {
	state, _, err := e.Read(ctx, id, "")
	return state, err
}

func (h Handle[O]) Result(ctx context.Context) (O, error) {
	var out O
	for {
		status, data, err := h.engine.Read(ctx, h.ID, "")
		if err != nil {
			return out, err
		}
		switch status {
		case "completed":
			err = json.Unmarshal(data, &out)
			return out, err
		case "cancelled":
			return out, ErrCancelled
		case "failed":
			return out, ErrFailed
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}
