package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/goravel/framework/contracts/database/orm"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

var _ contracts.Operations = (*Store)(nil)

func (s *Store) List(ctx context.Context, limit int) ([]models.Run, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("limit must be between 1 and 1000")
	}
	var runs []models.Run
	err := s.db.WithContext(ctx).Query().Table("gw_runs").
		Select("id", "workflow", "status", "failure_code", "generation", "due", "finished_at", "pruned_at").
		Where("queue", s.name).OrderByDesc("seq").Limit(limit).Get(&runs)
	return runs, err
}

func (s *Store) Show(ctx context.Context, id string) (models.History, error) {
	var row struct {
		models.Run
		Journal []byte
	}
	if err := findOne(s.db.WithContext(ctx).Query().Table("gw_runs").
		Select("id", "workflow", "status", "failure_code", "generation", "due", "finished_at", "pruned_at", "journal").
		Where("queue", s.name).Where("id", id), &row); err != nil {
		return models.History{}, err
	}
	if row.FailureCode == "journal_decoding" {
		return models.History{Run: row.Run, Steps: []models.StepInfo{}}, nil
	}
	var records map[string]struct {
		Kind, Failure string
		Attempts      int
		Until         time.Time
		Data          json.RawMessage
	}
	if err := json.Unmarshal(row.Journal, &records); err != nil {
		return models.History{}, err
	}
	history := models.History{Run: row.Run, Steps: []models.StepInfo{}}
	for key, r := range records {
		if key == "" {
			continue
		}
		kind, _, _ := strings.Cut(r.Kind, ":")
		history.Steps = append(history.Steps, models.StepInfo{Key: key, Kind: kind, Attempts: r.Attempts, Failure: r.Failure, Until: r.Until, Completed: r.Failure == "" && (r.Data != nil || kind == "sleep" && !time.Now().Before(r.Until))})
	}
	sort.Slice(history.Steps, func(i, j int) bool { return history.Steps[i].Key < history.Steps[j].Key })
	return history, nil
}

const retryRoots = `UPDATE gw_runs SET status='ready',
 due=now(),dispatch_after=now(),finished_at=NULL,wait_topic='',failure_code='',
 journal=COALESCE((SELECT jsonb_object_agg(key,value) FROM jsonb_each(journal)
 WHERE key<>'' AND NOT (value->>'Kind'='step' AND COALESCE(value->>'Failure','') IN ('failed','transient_exhausted'))),'{}'::jsonb)
 WHERE queue=? AND status='failed' AND parent IS NULL AND pruned_at IS NULL
 AND failure_code NOT IN ('child_not_found','input_decoding','signal_decoding','child_decoding','step_decoding','journal_decoding',
 'checkpoint_encoding','result_encoding')
 AND NOT EXISTS (SELECT 1 FROM jsonb_each(CASE WHEN jsonb_typeof(journal)='object' THEN journal ELSE '{}'::jsonb END) WHERE value->>'Kind'<>'step' AND COALESCE(value->>'Failure','')<>'')`

// Retry preserves completed effects, timers and consumed signals. Child results
// may already have been observed by a parent, so only retry failed roots.
func (s *Store) Retry(ctx context.Context, id string) error {
	result, err := s.db.WithContext(ctx).Query().Exec(retryRoots+" AND id=?", s.name, id)
	if err != nil {
		return err
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("%w: retry requires a failed root without encoding or decoding failures or failed waits", contracts.ErrConflict)
	}
	return nil
}

// Keep the identity, input and final result for duplicate submissions and joins.
func (s *Store) Prune(ctx context.Context, before time.Time) (int64, error) {
	if before.IsZero() || before.After(time.Now()) {
		return 0, errors.New("expected a retention cutoff in the past")
	}
	var count int64
	err := s.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		var ids []string
		if err := tx.Raw(`SELECT id FROM gw_runs WHERE queue=? AND finished_at<? AND pruned_at IS NULL
 AND status IN ('completed','cancelled') ORDER BY finished_at LIMIT ? FOR UPDATE SKIP LOCKED`, s.name, before, contracts.PruneBatchSize).Scan(&ids); err != nil || len(ids) == 0 {
			return err
		}
		if _, err := tx.Table("gw_signals").Where("run_id IN ?", ids).Delete(); err != nil {
			return err
		}
		result, err := tx.Table("gw_runs").Where("queue", s.name).Where("id IN ?", ids).Update(map[string]any{"journal": "{}", "pruned_at": time.Now().UTC()})
		if err == nil {
			count = result.RowsAffected
		}
		return err
	})
	return count, err
}

func (s *Store) Snapshot(ctx context.Context) (models.QueueStatus, error) {
	// Count the non-null failure column so a pre-003 schema fails the health check.
	var status models.QueueStatus
	err := s.db.WithContext(ctx).Query().Raw(`SELECT
 EXISTS (SELECT 1 FROM gw_paused_queues WHERE queue=?) AS paused,
 count(*) FILTER (WHERE status='ready') AS ready,
 count(*) FILTER (WHERE status='running') AS running,
 count(*) FILTER (WHERE status='waiting') AS waiting,
 count(failure_code) FILTER (WHERE status='failed') AS failed,
 count(*) FILTER (WHERE status='running' AND lease_until<=now()) AS expired_leases,
 COALESCE(floor(extract(epoch FROM now() - min(due) FILTER (WHERE status IN ('ready','waiting') AND due<=now()))),0)::bigint AS oldest_pending_seconds
 FROM gw_runs WHERE queue=? AND status IN ('ready','running','waiting','failed')`, s.name, s.name).Scan(&status)
	status.Store = "postgres"
	return status, err
}

func (s *Store) RetryAll(ctx context.Context, workflow string) (int64, error) {
	query := retryRoots
	args := []any{s.name}
	if workflow != "" {
		query += " AND workflow=?"
		args = append(args, workflow)
	}
	result, err := s.db.WithContext(ctx).Query().Exec(query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected, nil
}

func (s *Store) SetPaused(ctx context.Context, paused bool) error {
	return s.db.WithContext(ctx).Transaction(func(tx orm.Query) error {
		if _, err := tx.Exec(queueLock, s.name); err != nil {
			return err
		}
		if paused {
			_, err := tx.Exec("INSERT INTO gw_paused_queues(queue) VALUES (?) ON CONFLICT DO NOTHING", s.name)
			return err
		}
		_, err := tx.Table("gw_paused_queues").Where("queue", s.name).Delete()
		return err
	})
}
