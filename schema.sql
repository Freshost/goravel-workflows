CREATE TABLE IF NOT EXISTS gw_runs (
 id text PRIMARY KEY,
 workflow text NOT NULL,
 queue text NOT NULL,
 partition_key text NOT NULL,
 priority bigint NOT NULL,
 seq bigserial UNIQUE,
 parent text REFERENCES gw_runs(id),
 input jsonb NOT NULL,
 status text NOT NULL DEFAULT 'ready' CHECK(status IN ('ready','running','waiting','completed','failed','cancelled')),
 due timestamptz NOT NULL DEFAULT now(),
 dispatch_after timestamptz NOT NULL DEFAULT now(),
 lease_until timestamptz,
 generation bigint NOT NULL DEFAULT 0,
 journal jsonb NOT NULL DEFAULT '{}',
 output jsonb,
 wait_topic text NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS gw_due ON gw_runs(dispatch_after,due) WHERE status IN ('ready','waiting','running');
CREATE INDEX IF NOT EXISTS gw_order ON gw_runs(queue,partition_key,priority,seq) WHERE status IN ('ready','waiting','running');
CREATE INDEX IF NOT EXISTS gw_parent ON gw_runs(parent);
CREATE TABLE IF NOT EXISTS gw_signals (
 run_id text REFERENCES gw_runs(id),
 key text NOT NULL,
 topic text NOT NULL,
 seq bigserial,
 payload jsonb NOT NULL,
 received timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(run_id,key)
);
CREATE INDEX IF NOT EXISTS gw_inbox ON gw_signals(run_id,topic,seq);
CREATE TABLE IF NOT EXISTS gw_schedules (
 name text NOT NULL,
 workflow text NOT NULL,
 queue text NOT NULL,
 expression text NOT NULL,
 zone text NOT NULL,
 input jsonb NOT NULL,
 next_at timestamptz NOT NULL, PRIMARY KEY(queue,name)
);
