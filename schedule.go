package workflows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

var parser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

type Schedule struct {
	Name, Workflow, Expression, Zone string
	Input                            json.RawMessage
	Next                             time.Time
}
type Tick[T any] struct {
	Name          string
	ScheduledTime time.Time
	Input         T
}

func (s Schedule) next(now time.Time) (time.Time, error) {
	if strings.TrimSpace(s.Expression) == "" || s.Zone == "" || strings.ContainsAny(s.Zone, " \t\r\n") {
		return time.Time{}, errors.New("cron and timezone required")
	}
	plan, err := parser.Parse("CRON_TZ=" + s.Zone + " " + s.Expression)
	if err != nil {
		return time.Time{}, err
	}
	next := plan.Next(now)
	if next.IsZero() {
		return next, errors.New("cron has no next occurrence")
	}
	return next.UTC(), nil
}

func (e *PostgresStore) Schedule(ctx context.Context, s Schedule) error {
	if s.Name == "" || s.Workflow == "" {
		return errors.New("schedule and workflow names required")
	}
	next, err := s.next(time.Now())
	if err != nil {
		return err
	}
	if s.Input == nil {
		s.Input = json.RawMessage("null")
	}
	_, err = e.db.ExecContext(ctx, `INSERT INTO gw_schedules(name,workflow,queue,expression,zone,input,next_at)
 VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(queue,name) DO UPDATE SET
 workflow=excluded.workflow,expression=excluded.expression,zone=excluded.zone,input=excluded.input,next_at=excluded.next_at
 WHERE gw_schedules.queue=excluded.queue AND (gw_schedules.workflow,gw_schedules.expression,gw_schedules.zone,gw_schedules.input)
 IS DISTINCT FROM (excluded.workflow,excluded.expression,excluded.zone,excluded.input)`, s.Name, s.Workflow, e.name, s.Expression, s.Zone, string(s.Input), next)
	return err
}
func (e *PostgresStore) Unschedule(ctx context.Context, name string) error {
	_, err := e.db.ExecContext(ctx, "DELETE FROM gw_schedules WHERE queue=$1 AND name=$2", e.name, name)
	return err
}
func (e *PostgresStore) Schedules(ctx context.Context, prefix string) ([]Schedule, error) {
	rows, err := e.db.QueryContext(ctx, "SELECT name,workflow,expression,zone,input,next_at FROM gw_schedules WHERE queue=$1 AND starts_with(name,$2) ORDER BY name", e.name, prefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Schedule
	for rows.Next() {
		var s Schedule
		var data []byte
		if err := rows.Scan(&s.Name, &s.Workflow, &s.Expression, &s.Zone, &data, &s.Next); err != nil {
			return nil, err
		}
		s.Input = data
		list = append(list, s)
	}
	return list, rows.Err()
}

func (e *PostgresStore) fire(ctx context.Context) error {
	for i := 0; i < 64; i++ {
		err := e.fireOne(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}
func (e *PostgresStore) fireOne(ctx context.Context) error {
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var s Schedule
	var now time.Time
	var data []byte
	err = tx.QueryRowContext(ctx, `SELECT name,workflow,expression,zone,input,next_at,now() FROM gw_schedules
 WHERE queue=$1 AND next_at<=now() ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED`, e.name).Scan(&s.Name, &s.Workflow, &s.Expression, &s.Zone, &data, &s.Next, &now)
	if err != nil {
		return err
	}
	next, err := s.next(now)
	if err != nil {
		return err
	}
	// A missed tick is eligible only inside its original minute. Never replay a backlog.
	if now.UTC().Truncate(time.Minute).Equal(s.Next.UTC().Truncate(time.Minute)) {
		tick := Tick[json.RawMessage]{s.Name, s.Next.UTC(), data}
		a, err := request(s.Workflow, e.name, tick, Options{ID: "cron:" + e.name + ":" + s.Name + ":" + s.Next.UTC().Format(time.RFC3339)})
		if err != nil {
			return err
		}
		if err = insert(ctx, tx, a.params(nil)); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE gw_schedules SET next_at=$1 WHERE name=$2 AND queue=$3", next, s.Name, e.name); err != nil {
		return err
	}
	return tx.Commit()
}
