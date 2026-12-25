package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	"github.com/goravel/framework/database/db"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func (l *lease) lock(tx orm.Query) error {
	var row struct{ ID string }
	err := findOne(l.active(tx).Select("id").LockForUpdate(), &row)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.ErrLostLease
	}
	return err
}

// Lock the same row as Signal before rechecking the inbox. This closes the
// race between reading an empty inbox and committing a wait.
func (l *lease) Suspend(ctx context.Context, at time.Time, topic string, seq int64) error {
	return l.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		if err := l.lock(tx); err != nil {
			return err
		}
		if topic != "" {
			_, _, err := l.inbox(tx, topic, seq, at)
			if err == nil {
				at = time.Now()
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		_, err := tx.Table("gw_runs").Where("id", l.id).Update(map[string]any{
			"status": "waiting", "due": at, "dispatch_after": at, "wait_topic": topic, "lease_until": nil,
		})
		return err
	})
}

func (l *lease) Receive(ctx context.Context, topic string, seq int64, until time.Time) (int64, []byte, error) {
	var n int64
	var data []byte
	err := l.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		if err := l.lock(tx); err != nil {
			return err
		}
		var err error
		n, data, err = l.inbox(tx, topic, seq, until)
		return err
	})
	return n, data, err
}

func (l *lease) inbox(q orm.Query, topic string, seq int64, until time.Time) (int64, []byte, error) {
	var row struct {
		Seq     int64
		Payload []byte
	}
	err := findOne(q.Table("gw_signals").Select("seq", "payload").Where("run_id", l.id).Where("topic", topic).
		Where("seq > ?", seq).Where("received <= ?", until).OrderBy("seq"), &row)
	return row.Seq, row.Payload, err
}

func (e *Store) Signal(ctx context.Context, id, topic, key string, value any) error {
	if topic == "" || key == "" {
		return errors.New("signal topic and idempotency key required")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return e.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		var run struct{ Status string }
		if err := findOne(tx.Table("gw_runs").Select("status").Where("queue", e.name).Where("id", id).LockForUpdate(), &run); err != nil {
			return err
		}
		// Compare JSON in PostgreSQL so that object key order is irrelevant.
		var prior struct{ Same bool }
		err := findOne(tx.Table("gw_signals").SelectRaw("topic = ? AND payload = ?::jsonb AS same", topic, string(data)).
			Where("run_id", id).Where("key", key), &prior)
		if err == nil {
			if prior.Same {
				return nil
			}
			return contracts.ErrConflict
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if run.Status != "running" && run.Status != "waiting" && run.Status != "ready" {
			return contracts.ErrConflict
		}
		if err := tx.Table("gw_signals").Create(map[string]any{"run_id": id, "key": key, "topic": topic, "payload": string(data)}); err != nil {
			return err
		}
		_, err = tx.Table("gw_runs").Where("queue", e.name).Where("id", id).Where("wait_topic", topic).Update(map[string]any{"due": db.Raw("now()"), "dispatch_after": db.Raw("now()")})
		return err
	})
}

func (l *lease) Child(ctx context.Context, r models.Request) error {
	return l.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		if err := l.lock(tx); err != nil {
			return err
		}
		if r.Queue != l.queue {
			return contracts.ErrConflict
		}
		if r.Partition != "" {
			var conflict bool
			if err := tx.Raw(`WITH RECURSIVE ancestors AS (
 SELECT id,parent,partition_key FROM gw_runs WHERE queue=? AND id=?
 UNION
 SELECT p.id,p.parent,p.partition_key FROM gw_runs p JOIN ancestors a ON p.id=a.parent WHERE p.queue=?
)
SELECT EXISTS(SELECT 1 FROM ancestors WHERE partition_key=?)`, l.queue, l.id, l.queue, r.Partition).Scan(&conflict); err != nil {
				return err
			}
			if conflict {
				return contracts.ErrConflict
			}
		}
		return insert(tx, r, l.id)
	})
}

// A child insert locks the parent. Cancel each generation before reading its children.
func (e *Store) Cancel(ctx context.Context, id string, children bool) error {
	return e.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		var root struct{ ID string }
		if err := findOne(tx.Table("gw_runs").Select("id").Where("queue", e.name).Where("id", id).LockForUpdate(), &root); err != nil {
			return err
		}
		pending := []string{id}
		for len(pending) > 0 {
			id, pending = pending[0], pending[1:]
			_, err := tx.Table("gw_runs").Where("queue", e.name).Where("id", id).WhereIn("status", []any{"ready", "waiting", "running"}).
				Update(map[string]any{"status": "cancelled", "lease_until": nil, "finished_at": db.Raw("clock_timestamp()")})
			if err != nil || !children {
				return err
			}
			var ids []string
			if err := tx.Table("gw_runs").Where("queue", e.name).Where("parent", id).Pluck("id", &ids); err != nil {
				return err
			}
			pending = append(pending, ids...)
		}
		return nil
	})
}
