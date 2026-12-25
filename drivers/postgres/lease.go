package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	"github.com/goravel/framework/database/db"

	"github.com/freshost/goravel-workflows/contracts"
)

type lease struct {
	db        orm.Orm
	id, queue string
	gen       int64
}

func (l *lease) Renew(ctx context.Context, d time.Duration) error {
	return l.update(ctx, map[string]any{"lease_until": db.Raw("clock_timestamp()+?*interval '1 millisecond'", d.Milliseconds())})
}

func (l *lease) Checkpoint(ctx context.Context, data []byte) error {
	return payloadError(l.update(ctx, map[string]any{"journal": string(data)}))
}

func (l *lease) Finish(ctx context.Context, data []byte, success bool) error {
	values := map[string]any{"status": "failed", "lease_until": nil, "finished_at": db.Raw("clock_timestamp()")}
	if success {
		values["status"] = "completed"
		values["output"] = string(data)
		return payloadError(l.update(ctx, values))
	}
	return l.update(ctx, values)
}

// PostgreSQL rejects some valid JSON, including escaped NUL and numbers
// outside the numeric range. The failed UPDATE leaves the prior journal intact.
func payloadError(err error) error {
	var state interface{ SQLState() string }
	if errors.As(err, &state) {
		switch state.SQLState() {
		case "22P05", "22P02", "22021", "22003", "54000", "54001":
			return contracts.ErrInvalidPayload
		}
	}
	return err
}

func (l *lease) Fail(ctx context.Context, code string) error {
	return l.update(ctx, map[string]any{"status": "failed", "failure_code": code, "lease_until": nil, "finished_at": db.Raw("clock_timestamp()")})
}

func (l *lease) SuspendChild(ctx context.Context, id string, deadline time.Time) error {
	return l.update(ctx, map[string]any{"status": "waiting", "wait_child": id, "due": deadline, "dispatch_after": db.Raw("now()"), "lease_until": nil})
}

func (l *lease) active(q orm.Query) orm.Query {
	return q.Table("gw_runs").Where("queue", l.queue).Where("id", l.id).Where("generation", l.gen).Where("status", "running").Where("lease_until > clock_timestamp()")
}

func (l *lease) update(ctx context.Context, values map[string]any) error {
	result, err := l.active(l.db.WithContext(ctx).Query()).Update(values)
	if err != nil {
		return err
	}
	if result.RowsAffected != 1 {
		return contracts.ErrLostLease
	}
	return nil
}

const queueLock = "SELECT pg_advisory_xact_lock(hashtextextended(?, 142))"

// Running and suspended owners precede every ready run, including manual retries.
// Generation must remain monotonic for fencing even after a run is requeued.
const eligible = `r.queue=? AND NOT EXISTS (SELECT 1 FROM gw_paused_queues WHERE queue=r.queue) AND ((r.status IN ('ready','waiting') AND r.due<=now())
 OR (r.status='running' AND r.lease_until<=now())
 OR (r.status='waiting' AND r.wait_child IS NOT NULL AND EXISTS (
 SELECT 1 FROM gw_runs child WHERE child.id=r.wait_child AND child.parent=r.id
 AND child.queue=r.queue AND child.status IN ('completed','failed','cancelled'))))
 AND (r.partition_key='' OR NOT EXISTS(
 SELECT 1 FROM gw_runs p WHERE p.queue=r.queue AND p.partition_key=r.partition_key
 AND p.status IN ('ready','waiting','running') AND
 (p.status='ready',p.priority,p.seq)<(r.status='ready',r.priority,r.seq)))`

func (e *Store) Due(ctx context.Context) ([]string, error) {
	if err := e.fire(ctx); err != nil {
		slog.Error("workflow schedule scan failed", "queue", e.name, "error_type", fmt.Sprintf("%T", err))
	}
	var ids []string
	err := e.db.WithContext(ctx).Query().Raw(`WITH batch AS (
 SELECT id FROM gw_runs r WHERE `+eligible+` AND dispatch_after<=now()
 ORDER BY dispatch_after,priority,seq LIMIT ? FOR UPDATE SKIP LOCKED)
 UPDATE gw_runs SET dispatch_after=now()+interval '30 seconds'
 FROM batch WHERE gw_runs.id=batch.id RETURNING gw_runs.id`, e.name, contracts.DueBatchSize).Scan(&ids)
	return ids, err
}

func (e *Store) Claim(ctx context.Context, id string, limit int, ttl time.Duration) (*contracts.Claim, error) {
	var row struct {
		Workflow       string
		Input, Journal []byte
		Generation     int64
	}
	err := e.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		// Serialize only the admission decision across competing worker processes.
		if _, err := tx.Exec(queueLock, e.name); err != nil {
			return err
		}
		return tx.Raw(`UPDATE gw_runs r SET status='running',generation=generation+1,
 lease_until=now()+?*interval '1 millisecond', failure_code='',wait_topic='',wait_child=NULL WHERE `+eligible+`
 AND id=? AND (?::integer<=0 OR (SELECT count(*) FROM gw_runs WHERE queue=? AND status='running' AND lease_until>now())<?)
 RETURNING workflow,input,journal,generation`, ttl.Milliseconds(), e.name, id, limit, e.name, limit).Scan(&row)
	})
	if err != nil {
		return nil, err
	}
	// Raw.Scan leaves the destination empty if another worker won the claim.
	if row.Generation == 0 {
		return nil, sql.ErrNoRows
	}
	return &contracts.Claim{Lease: &lease{db: e.db, id: id, queue: e.name, gen: row.Generation}, Workflow: row.Workflow, Input: row.Input, Journal: row.Journal}, nil
}

func (l *lease) WaitForDefinition(ctx context.Context, at time.Time) error {
	return l.update(ctx, map[string]any{
		"status": "waiting", "due": at, "dispatch_after": at, "lease_until": nil,
		"failure_code": "definition_unavailable",
	})
}
