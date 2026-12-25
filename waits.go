package workflows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

func (l *pgLease) lock(ctx context.Context, tx *sql.Tx) error {
	var ok bool
	return tx.QueryRowContext(ctx, "SELECT true FROM gw_runs WHERE id=$1 AND generation=$2 AND status='running' AND lease_until>clock_timestamp() FOR UPDATE", l.id, l.gen).Scan(&ok)
}

// Lock the same row as Signal before rechecking the inbox. This closes the
// race between reading an empty inbox and committing a wait.
func (l *pgLease) Suspend(ctx context.Context, at time.Time, topic string, seq int64) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = l.lock(ctx, tx); err != nil {
		return err
	}
	if topic != "" {
		_, _, err = l.inbox(ctx, tx, topic, seq, at)
		if err == nil {
			at = time.Now()
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE gw_runs SET status='waiting',due=$2,dispatch_after=$2,wait_topic=$3,lease_until=NULL WHERE id=$1", l.id, at, topic)
	if err != nil {
		return err
	}
	return tx.Commit()
}

type reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (c *Context) cursor(topic string) int64 {
	var seq int64
	for _, r := range c.journal {
		if r.Kind == "signal:"+topic {
			seq = max(seq, r.Signal)
		}
	}
	return seq
}
func (l *pgLease) Receive(ctx context.Context, topic string, seq int64, until time.Time) (int64, []byte, error) {
	return l.inbox(ctx, l.db, topic, seq, until)
}
func (l *pgLease) inbox(ctx context.Context, db reader, topic string, seq int64, until time.Time) (int64, []byte, error) {
	var data []byte
	err := db.QueryRowContext(ctx, "SELECT seq,payload FROM gw_signals WHERE run_id=$1 AND topic=$2 AND seq>$3 AND received<=$4 ORDER BY seq LIMIT 1", l.id, topic, seq, until).Scan(&seq, &data)
	return seq, data, err
}

func (e *PostgresStore) Signal(ctx context.Context, id, topic, key string, value any) error {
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
	seq, data, err := c.lease.Receive(c, topic, c.cursor(topic), r.Until)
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
	a, err := request(d.Name, c.e.name, in, o)
	if err != nil {
		return Handle[O]{}, err
	}
	if err = c.lease.Child(c, a); errors.Is(err, ErrConflict) {
		return Handle[O]{}, err
	}
	must(err)
	return Lookup[O](c.e, o.ID), nil
}

func (l *pgLease) Child(ctx context.Context, r Request) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = l.lock(ctx, tx); err != nil {
		return err
	}
	if err = insert(ctx, tx, params(r, l.id)); err != nil {
		return err
	}
	return tx.Commit()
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
	state, data, err := c.e.Read(c, h.ID, c.ID)
	must(err)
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
func (e *PostgresStore) Cancel(ctx context.Context, id string, children bool) error {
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
