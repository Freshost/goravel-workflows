// Package workflow runs replayable Go handlers over Goravel queues.
package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	"github.com/goravel/framework/contracts/queue"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/drivers/postgres"
	"github.com/freshost/goravel-workflows/models"
)

var (
	ErrFailed    = errors.New("workflow failed")
	ErrCancelled = errors.New("workflow cancelled")
)

type Definition[I, O any] struct{ Name string }

type Handle[O any] struct {
	ID     string
	engine *Engine
}

type handler func(*Context, json.RawMessage) (any, error)

// Configure limits before serving. Limits apply across all workers of this queue.
type Engine struct {
	base context.Context
	contracts.Store
	queues           queue.Queue
	connection, name string
	handlers         map[string]handler
	Limit            int
	RetentionDays    int
	OnEvent          func(Event)
	BrokerHealth     func(context.Context, string) error
	lease            time.Duration
}

func New(db orm.Orm, queues queue.Queue, connection, name string) (*Engine, error) {
	if db == nil {
		return nil, errors.New("database required")
	}
	return NewWithStore(postgres.New(db, name), queues, connection)
}

func NewWithStore(store contracts.Store, queues queue.Queue, connection string) (*Engine, error) {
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

func (d Definition[I, O]) Start(ctx context.Context, e *Engine, in I, o models.Options) (Handle[O], error) {
	a, err := models.NewRequest(d.Name, e.name, in, o)
	if err == nil {
		err = e.Create(ctx, a)
	}
	if err != nil {
		return Handle[O]{}, err
	}
	return Lookup[O](e, o.ID), nil
}

func (d Definition[I, O]) EnqueueInTransaction(e *Engine, tx orm.Query, in I, o models.Options) (Handle[O], error) {
	a, err := models.NewRequest(d.Name, e.name, in, o)
	if err != nil {
		return Handle[O]{}, err
	}
	if err = e.CreateTx(tx, a); err != nil {
		return Handle[O]{}, err
	}
	return Lookup[O](e, o.ID), nil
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
