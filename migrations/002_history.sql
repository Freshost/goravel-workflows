ALTER TABLE gw_runs ADD COLUMN finished_at timestamptz;
ALTER TABLE gw_runs ADD COLUMN pruned_at timestamptz;
UPDATE gw_runs SET finished_at=now() WHERE status IN ('failed','completed','cancelled');
CREATE INDEX gw_retention ON gw_runs(queue,finished_at) WHERE pruned_at IS NULL AND status IN ('completed','cancelled');
