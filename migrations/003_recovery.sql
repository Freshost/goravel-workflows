ALTER TABLE gw_runs ADD COLUMN wait_child text;
ALTER TABLE gw_runs ADD COLUMN failure_code text NOT NULL DEFAULT '';
