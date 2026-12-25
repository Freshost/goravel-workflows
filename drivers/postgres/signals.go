package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func (l *lease) lock(ctx context.Context, tx *sql.Tx) error {
	var ok bool
	return tx.QueryRowContext(ctx, "SELECT true FROM gw_runs WHERE id=$1 AND generation=$2 AND status='running' AND lease_until>clock_timestamp() FOR UPDATE", l.id, l.gen).Scan(&ok)
}

// Lock the same row as Signal before rechecking the inbox. This closes the
// race between reading an empty inbox and committing a wait.
func (l *lease) Suspend(ctx context.Context, at time.Time, topic string, seq int64) error {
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

func (l *lease) Receive(ctx context.Context, topic string, seq int64, until time.Time) (int64, []byte, error) {
	return l.inbox(ctx, l.db, topic, seq, until)
}

func (l *lease) inbox(ctx context.Context, db reader, topic string, seq int64, until time.Time) (int64, []byte, error) {
	var data []byte
	err := db.QueryRowContext(ctx, "SELECT seq,payload FROM gw_signals WHERE run_id=$1 AND topic=$2 AND seq>$3 AND received<=$4 ORDER BY seq LIMIT 1", l.id, topic, seq, until).Scan(&seq, &data)
	return seq, data, err
}

func (e *Store) Signal(ctx context.Context, id, topic, key string, value any) error {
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
		return contracts.ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if state != "running" && state != "waiting" && state != "ready" {
		return contracts.ErrConflict
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO gw_signals(run_id,key,topic,payload) VALUES($1,$2,$3,$4)", id, key, topic, string(data)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE gw_runs SET due=now(),dispatch_after=now() WHERE id=$1 AND wait_topic=$2", id, topic); err != nil {
		return err
	}
	return tx.Commit()
}

func (l *lease) Child(ctx context.Context, r models.Request) error {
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

// Lock each generation of the tree before discovering its children. A racing
// child insertion must hold its parent's row lock and cannot escape cancellation.
func (e *Store) Cancel(ctx context.Context, id string, children bool) error {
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
