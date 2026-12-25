package workflows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

func (c *Context) lock(tx *sql.Tx) error {
	var ok bool
	return tx.QueryRowContext(c, "SELECT true FROM gw_runs WHERE id=$1 AND generation=$2 AND status='running' AND lease_until>clock_timestamp() FOR UPDATE", c.ID, c.gen).Scan(&ok)
}

// Lock the same row as Signal before rechecking the inbox. This closes the
// race between reading an empty inbox and committing a wait.
func (c *Context) suspend(p pause) error {
	tx, err := c.e.db.BeginTx(c, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = c.lock(tx); err != nil {
		return err
	}
	if p.topic != "" {
		_, _, err = c.inbox(tx, p.topic, p.at)
		if err == nil {
			p.at = time.Now()
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	_, err = tx.ExecContext(c, "UPDATE gw_runs SET status='waiting',due=$2,dispatch_after=$2,wait_topic=$3,lease_until=NULL WHERE id=$1", c.ID, p.at, p.topic)
	if err != nil {
		return err
	}
	return tx.Commit()
}

type reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (c *Context) inbox(db reader, topic string, until time.Time) (int64, []byte, error) {
	var seq int64
	for _, r := range c.journal {
		if r.Kind == "signal:"+topic {
			seq = max(seq, r.Signal)
		}
	}
	var data []byte
	err := db.QueryRowContext(c, "SELECT seq,payload FROM gw_signals WHERE run_id=$1 AND topic=$2 AND seq>$3 AND received<=$4 ORDER BY seq LIMIT 1", c.ID, topic, seq, until).Scan(&seq, &data)
	return seq, data, err
}

func (e *Engine) Signal(ctx context.Context, id, topic, key string, value any) error {
	if topic == "" || key == "" {
		return errors.New("signal topic and idempotency key required")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	if err = tx.QueryRowContext(ctx, "SELECT status FROM gw_runs WHERE id=$1 FOR UPDATE", id).Scan(&state); err != nil {
		return err
	}
	var same bool
	err = tx.QueryRowContext(ctx, "SELECT topic=$3 AND payload=$4::jsonb FROM gw_signals WHERE run_id=$1 AND key=$2", id, key, topic, string(data)).Scan(&same)
	if err == nil {
		if same {
			return nil
		}
		return ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if state != "running" && state != "waiting" && state != "ready" {
		return ErrConflict
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO gw_signals(run_id,key,topic,payload) VALUES($1,$2,$3,$4)", id, key, topic, string(data)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE gw_runs SET due=now(),dispatch_after=now() WHERE id=$1 AND wait_topic=$2", id, topic); err != nil {
		return err
	}
	return tx.Commit()
}

func WaitForSignal[T any](c *Context, key, topic string, timeout time.Duration) (T, error) {
	if topic == "" {
		panic("empty signal topic")
	}
	r := c.begin(key, "signal:"+topic)
	if r.Data != nil || r.Failure != "" {
		return decode[T](r)
	}
	if r.Until.IsZero() {
		r.Until = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
		if timeout > 0 {
			r.Until = time.Now().Add(timeout)
		}
		c.save(key, r)
	}
	seq, data, err := c.inbox(c.e.db, topic, r.Until)
	if errors.Is(err, sql.ErrNoRows) {
		if time.Now().Before(r.Until) {
			panic(pause{r.Until, topic})
		}
		r.Failure = "timeout"
	} else {
		must(err)
		r.Signal, r.Data = seq, data
	}
	c.save(key, r)
	return decode[T](r)
}

// Child starts once, even when the parent replays before the first join.
func (d Definition[I, O]) Child(c *Context, in I, o Options) (Handle[O], error) {
	a, err := args(d.Name, c.e.name, in, o, c.ID)
	if err != nil {
		return Handle[O]{}, err
	}
	tx, err := c.e.db.BeginTx(c, nil)
	must(err)
	defer tx.Rollback()
	must(c.lock(tx))
	if err = insert(c, tx, a); errors.Is(err, ErrConflict) {
		return Handle[O]{}, err
	}
	must(err)
	must(tx.Commit())
	return Lookup[O](c.e, o.ID), nil
}

func (h Handle[O]) Await(c *Context, key string, timeout time.Duration) (O, error) {
	r := c.begin(key, "child:"+h.ID)
	if r.Data != nil || r.Failure != "" {
		return decode[O](r)
	}
	if timeout > 0 && r.Until.IsZero() {
		r.Until = time.Now().Add(timeout)
		c.save(key, r)
	}
	var state string
	var data []byte
	must(c.e.db.QueryRowContext(c, "SELECT status,output FROM gw_runs WHERE id=$1 AND parent=$2", h.ID, c.ID).Scan(&state, &data))
	switch state {
	case "completed":
		r.Data = data
	case "failed", "cancelled":
		r.Failure = state
	default:
		next := time.Now().Add(time.Second)
		if r.Until.IsZero() {
			panic(pause{at: next})
		}
		if time.Now().Before(r.Until) {
			if r.Until.Before(next) {
				next = r.Until
			}
			panic(pause{at: next})
		}
		r.Failure = "timeout"
	}
	c.save(key, r)
	return decode[O](r)
}

// Lock each generation of the tree before discovering its children. A racing
// child insertion must hold its parent's row lock and cannot escape cancellation.
func (e *Engine) Cancel(ctx context.Context, id string, children bool) error {
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	pending := []string{id}
	for len(pending) > 0 {
		id, pending = pending[0], pending[1:]
		_, err = tx.ExecContext(ctx, "UPDATE gw_runs SET status='cancelled',lease_until=NULL WHERE id=$1 AND status IN ('ready','waiting','running')", id)
		if err != nil {
			return err
		}
		if !children {
			break
		}
		rows, err := tx.QueryContext(ctx, "SELECT id FROM gw_runs WHERE parent=$1", id)
		if err != nil {
			return err
		}
		for rows.Next() {
			var child string
			if err = rows.Scan(&child); err != nil {
				rows.Close()
				return err
			}
			pending = append(pending, child)
		}
		if err = rows.Err(); err != nil {
			return err
		}
	}
	return tx.Commit()
}
