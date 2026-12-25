package workflows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/goravel/framework/contracts/queue"
)

type wake struct{ e *Engine }

func (j wake) Signature() string { return "workflows.resume." + j.e.name }
func (j wake) Handle(args ...any) error {
	if len(args) != 1 {
		return errors.New("invalid wake-up")
	}
	id, ok := args[0].(string)
	if !ok || id == "" {
		return errors.New("invalid run ID")
	}
	return j.e.Resume(j.e.base, id)
}

// A suspended partition head retains its place through retries. Claim rechecks
// eligibility because broker ordering, duplicate deliveries and timing can vary.
const eligible = `r.queue=$1 AND ((r.status IN ('ready','waiting') AND r.due<=now())
 OR (r.status='running' AND r.lease_until<=now()))
 AND (r.partition_key='' OR NOT EXISTS(
 SELECT 1 FROM gw_runs p WHERE p.queue=r.queue AND p.partition_key=r.partition_key
 AND p.status IN ('ready','waiting','running') AND
 (p.generation=0,p.priority,p.seq)<(r.generation=0,r.priority,r.seq)))`

// Dispatch reserves a short publication window. Even a successful publish is
// retried if the worker never claims it. No transaction spans a broker call.
func (e *Engine) Dispatch(ctx context.Context) error {
	if err := e.fire(ctx); err != nil {
		return err
	}
	rows, err := e.db.QueryContext(ctx, `WITH batch AS (
 SELECT id FROM gw_runs r WHERE `+eligible+` AND dispatch_after<=now()
 ORDER BY dispatch_after,priority,seq LIMIT 64 FOR UPDATE SKIP LOCKED)
 UPDATE gw_runs SET dispatch_after=now()+interval '30 seconds'
 FROM batch WHERE gw_runs.id=batch.id RETURNING gw_runs.id`, e.name)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var failure error
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.queues.Job(wake{e}, []queue.Arg{{Type: "string", Value: id}}).OnConnection(e.connection).OnQueue(e.name).Dispatch(); err != nil {
			failure = err
		}
	}
	return failure
}

func (e *Engine) RunDispatcher(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := e.Dispatch(ctx); err != nil && ctx.Err() == nil {
			slog.Error("workflow dispatch failed", "queue", e.name, "error_type", fmt.Sprintf("%T", err))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (e *Engine) claim(ctx context.Context, id string) (*Context, string, []byte, error) {
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, "", nil, err
	}
	defer tx.Rollback()
	// Serialize only the admission decision across competing worker processes.
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 142))", e.name); err != nil {
		return nil, "", nil, err
	}
	c := &Context{Context: ctx, e: e, ID: id, seen: map[string]bool{}}
	var name string
	var input, raw []byte
	err = tx.QueryRowContext(ctx, `UPDATE gw_runs r SET status='running',generation=generation+1,
 lease_until=now()+$3*interval '1 millisecond', wait_topic='' WHERE `+eligible+`
 AND id=$2 AND ($4::integer<=0 OR (SELECT count(*) FROM gw_runs WHERE queue=$1 AND status='running' AND lease_until>now())<$4)
 RETURNING workflow,input,journal,generation`, e.name, id, e.lease.Milliseconds(), e.Limit).Scan(&name, &input, &raw, &c.gen)
	if err != nil {
		return nil, "", nil, err
	}
	if e.handlers[name] == nil {
		return nil, "", nil, errors.New("unregistered workflow version")
	}
	if err = json.Unmarshal(raw, &c.journal); err != nil {
		return nil, "", nil, err
	}
	return c, name, input, tx.Commit()
}

func (e *Engine) Resume(ctx context.Context, id string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c, name, input, err := e.claim(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(e.lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				heartbeat, stop := context.WithTimeout(ctx, e.lease/3)
				err := c.update(heartbeat, "lease_until=clock_timestamp()+$3*interval '1 millisecond'", e.lease.Milliseconds())
				stop()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	defer func() { cancel(); <-done }()
	return c.execute(e.handlers[name], input)
}

func (c *Context) update(ctx context.Context, set string, values ...any) error {
	result, err := c.e.db.ExecContext(ctx, "UPDATE gw_runs SET "+set+" WHERE id=$1 AND generation=$2 AND status='running' AND lease_until>clock_timestamp()", append([]any{c.ID, c.gen}, values...)...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrLostLease
	}
	return err
}
