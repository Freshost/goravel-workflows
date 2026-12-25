package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/goravel/framework/contracts/database/orm"
	"github.com/robfig/cron/v3"

	"github.com/freshost/goravel-workflows/models"
)

var parser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

func nextOccurrence(s models.Schedule, now time.Time) (time.Time, error) {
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

func (e *Store) Schedule(ctx context.Context, s models.Schedule) error {
	if s.Name == "" || s.Workflow == "" {
		return errors.New("schedule and workflow names required")
	}
	next, err := nextOccurrence(s, time.Now())
	if err != nil {
		return err
	}
	if s.Input == nil {
		s.Input = json.RawMessage("null")
	}
	_, err = e.db.WithContext(ctx).Query().Exec(`INSERT INTO gw_schedules(name,workflow,queue,expression,zone,input,next_at)
 VALUES(?,?,?,?,?,?,?) ON CONFLICT(queue,name) DO UPDATE SET
 workflow=excluded.workflow,expression=excluded.expression,zone=excluded.zone,input=excluded.input,next_at=excluded.next_at,retry_after=NULL
 WHERE gw_schedules.queue=excluded.queue AND (gw_schedules.workflow,gw_schedules.expression,gw_schedules.zone,gw_schedules.input)
 IS DISTINCT FROM (excluded.workflow,excluded.expression,excluded.zone,excluded.input)`, s.Name, s.Workflow, e.name, s.Expression, s.Zone, string(s.Input), next)
	return err
}

func (e *Store) Unschedule(ctx context.Context, name string) error {
	_, err := e.db.WithContext(ctx).Query().Table("gw_schedules").Where("queue", e.name).Where("name", name).Delete()
	return err
}

func (e *Store) Schedules(ctx context.Context, prefix string) ([]models.Schedule, error) {
	var list []models.Schedule
	err := e.db.WithContext(ctx).Query().Table("gw_schedules").Select("name", "workflow", "expression", "zone", "input", "next_at AS next").
		Where("queue", e.name).Where("starts_with(name, ?)", prefix).OrderBy("name").Get(&list)
	return list, err
}

func (e *Store) fire(ctx context.Context) error {
	for i := 0; i < 64; i++ {
		var row models.Schedule
		err := e.fireOne(ctx, &row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err == nil {
			continue
		}
		if row.Name == "" || ctx.Err() != nil {
			return err
		}
		// Preserve the original tick. A concurrent reschedule must win.
		slog.Error("workflow schedule deferred", "queue", e.name, "schedule", row.Name, "error_type", fmt.Sprintf("%T", err))
		if _, err = e.db.WithContext(ctx).Query().Exec(`UPDATE gw_schedules SET retry_after=now()+interval '1 minute'
   WHERE queue=? AND name=? AND next_at=? AND (retry_after IS NULL OR retry_after<=now())`, e.name, row.Name, row.Next); err != nil {
			return err
		}
	}
	return nil
}

func (e *Store) fireOne(ctx context.Context, s *models.Schedule) error {
	return e.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		var row struct {
			Name, Workflow, Expression, Zone string
			Input                            []byte
			NextAt, CheckedAt                time.Time
		}
		err := tx.Raw(`SELECT name,workflow,expression,zone,input,next_at,now() AS checked_at FROM gw_schedules
 WHERE queue=? AND next_at<=now() AND (retry_after IS NULL OR retry_after<=now()) ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED`, e.name).Scan(&row)
		if err != nil {
			return err
		}
		if row.Name == "" {
			return sql.ErrNoRows
		}
		now := row.CheckedAt
		*s = models.Schedule{Name: row.Name, Workflow: row.Workflow, Zone: row.Zone, Expression: row.Expression, Next: row.NextAt, Input: row.Input}
		next, err := nextOccurrence(*s, now)
		if err != nil {
			return err
		}
		// A missed tick is eligible only inside its original minute. Never replay a backlog.
		if now.UTC().Truncate(time.Minute).Equal(s.Next.UTC().Truncate(time.Minute)) {
			tick := models.Tick[json.RawMessage]{Name: s.Name, ScheduledTime: s.Next.UTC(), Input: s.Input}
			a, err := models.NewRequest(s.Workflow, e.name, tick, models.Options{ID: "cron:" + e.name + ":" + s.Name + ":" + s.Next.UTC().Format(time.RFC3339)})
			if err != nil {
				return err
			}
			if err = insert(tx, a, nil); err != nil {
				return err
			}
		}
		_, err = tx.Table("gw_schedules").Where("name", s.Name).Where("queue", e.name).Update(map[string]any{"next_at": next, "retry_after": nil})
		return err
	})
}
