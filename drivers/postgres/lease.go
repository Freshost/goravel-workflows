package postgres

import (
	"context"
	"database/sql"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
)

type lease struct {
	db  *sql.DB
	id  string
	gen int64
}

func (l *lease) Renew(ctx context.Context, d time.Duration) error {
	return l.update(ctx, "lease_until=clock_timestamp()+$3*interval '1 millisecond'", d.Milliseconds())
}

func (l *lease) Checkpoint(ctx context.Context, data []byte) error {
	return l.update(ctx, "journal=$3::jsonb", string(data))
}

func (l *lease) Finish(ctx context.Context, data []byte, success bool) error {
	if !success {
		return l.update(ctx, "status='failed',lease_until=NULL")
	}
	return l.update(ctx, "status='completed',output=$3::jsonb,lease_until=NULL", string(data))
}

// A suspended partition head retains its place through retries. Claim rechecks
// eligibility because broker ordering, duplicate deliveries and timing can vary.
const eligible = `r.queue=$1 AND ((r.status IN ('ready','waiting') AND r.due<=now())
 OR (r.status='running' AND r.lease_until<=now()))
 AND (r.partition_key='' OR NOT EXISTS(
 SELECT 1 FROM gw_runs p WHERE p.queue=r.queue AND p.partition_key=r.partition_key
 AND p.status IN ('ready','waiting','running') AND
 (p.generation=0,p.priority,p.seq)<(r.generation=0,r.priority,r.seq)))`

func (e *Store) Due(ctx context.Context) ([]string, error) {
	if err := e.fire(ctx); err != nil {
		return nil, err
	}
	rows, err := e.db.QueryContext(ctx, `WITH batch AS (
 SELECT id FROM gw_runs r WHERE `+eligible+` AND dispatch_after<=now()
 ORDER BY dispatch_after,priority,seq LIMIT 64 FOR UPDATE SKIP LOCKED)
 UPDATE gw_runs SET dispatch_after=now()+interval '30 seconds'
 FROM batch WHERE gw_runs.id=batch.id RETURNING gw_runs.id`, e.name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

func (e *Store) Claim(ctx context.Context, id string, limit int, ttl time.Duration) (*contracts.Claim, error) {
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Serialize only the admission decision across competing worker processes.
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 142))", e.name); err != nil {
		return nil, err
	}
	l := &lease{db: e.db, id: id}
	var name string
	var input, raw []byte
	err = tx.QueryRowContext(ctx, `UPDATE gw_runs r SET status='running',generation=generation+1,
 lease_until=now()+$3*interval '1 millisecond', wait_topic='' WHERE `+eligible+`
 AND id=$2 AND ($4::integer<=0 OR (SELECT count(*) FROM gw_runs WHERE queue=$1 AND status='running' AND lease_until>now())<$4)
 RETURNING workflow,input,journal,generation`, e.name, id, ttl.Milliseconds(), limit).Scan(&name, &input, &raw, &l.gen)
	if err != nil {
		return nil, err
	}
	return &contracts.Claim{Lease: l, Workflow: name, Input: input, Journal: raw}, tx.Commit()
}

func (c *lease) update(ctx context.Context, set string, values ...any) error {
	result, err := c.db.ExecContext(ctx, "UPDATE gw_runs SET "+set+" WHERE id=$1 AND generation=$2 AND status='running' AND lease_until>clock_timestamp()", append([]any{c.id, c.gen}, values...)...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return contracts.ErrLostLease
	}
	return err
}
