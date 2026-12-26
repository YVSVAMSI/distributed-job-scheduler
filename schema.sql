CREATE TABLE IF NOT EXISTS jobs(
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), tenant text NOT NULL,
 payload jsonb NOT NULL DEFAULT '{}', priority int NOT NULL DEFAULT 0,
 max_attempts int NOT NULL DEFAULT 4,
 schedule text NOT NULL DEFAULT '', zone text NOT NULL DEFAULT 'UTC',
 policy text NOT NULL DEFAULT 'once', next_at timestamptz, cancelled boolean NOT NULL DEFAULT false,
 trace text NOT NULL DEFAULT '', created timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS runs(
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, job_id uuid NOT NULL REFERENCES jobs,
 scheduled_for timestamptz NOT NULL, available timestamptz NOT NULL,
 tenant text NOT NULL, priority int NOT NULL DEFAULT 0, shard int NOT NULL DEFAULT 0,
 state text NOT NULL DEFAULT 'pending', attempt int NOT NULL DEFAULT 0,
 fencing_token bigint NOT NULL DEFAULT 0, lease_expiry timestamptz,
 started timestamptz, finished timestamptz, UNIQUE(job_id,scheduled_for)
);
CREATE INDEX IF NOT EXISTS due ON runs(state,available) WHERE state='pending';
CREATE INDEX IF NOT EXISTS expiry ON runs(lease_expiry) WHERE state IN ('leased','running');
CREATE TABLE IF NOT EXISTS events(
 seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, run_id bigint NOT NULL,
 kind text NOT NULL, token bigint NOT NULL, current_token bigint NOT NULL, at timestamptz DEFAULT clock_timestamp());
CREATE INDEX IF NOT EXISTS history ON events(run_id,seq);
CREATE OR REPLACE FUNCTION record_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND OLD.state IN ('leased','running') AND NEW.state IN ('pending','dead') AND OLD.lease_expiry<=statement_timestamp() THEN
 INSERT INTO events(run_id,kind,token,current_token) VALUES(NEW.id,'expired',NEW.fencing_token,NEW.fencing_token);
 END IF;
 IF TG_OP='INSERT' OR NEW.state<>OLD.state THEN
 INSERT INTO events(run_id,kind,token,current_token) VALUES(NEW.id,CASE WHEN TG_OP='INSERT' THEN 'created' ELSE NEW.state END,NEW.fencing_token,NEW.fencing_token);
 END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER audit AFTER INSERT OR UPDATE OF state ON runs FOR EACH ROW EXECUTE FUNCTION record_run();
CREATE TABLE IF NOT EXISTS effects(run_id bigint PRIMARY KEY REFERENCES runs,token bigint NOT NULL,result text NOT NULL,worker_time timestamptz);
CREATE INDEX IF NOT EXISTS schedules ON jobs(next_at) WHERE next_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS tenants(name text PRIMARY KEY, rate int NOT NULL DEFAULT 10000 CHECK(rate>0), next_slot timestamptz NOT NULL DEFAULT '-infinity', served timestamptz NOT NULL DEFAULT '-infinity');
CREATE OR REPLACE FUNCTION add_tenant() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO tenants(name) VALUES(NEW.tenant) ON CONFLICT DO NOTHING;
 RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER register AFTER INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION add_tenant();
CREATE INDEX IF NOT EXISTS ready ON runs(tenant, priority DESC,available,id) INCLUDE(shard) WHERE state='pending';
CREATE TABLE IF NOT EXISTS dependencies(child uuid REFERENCES jobs,parent uuid REFERENCES jobs,PRIMARY KEY(child,parent));
CREATE INDEX IF NOT EXISTS blocked ON runs(job_id) WHERE state='blocked';
CREATE INDEX IF NOT EXISTS expired ON events(seq) WHERE kind='expired';
CREATE INDEX IF NOT EXISTS starts ON runs(started) WHERE started IS NOT NULL;

CREATE TABLE IF NOT EXISTS shard_epochs(
 shard int PRIMARY KEY CHECK (shard BETWEEN 0 AND 63),
 epoch bigint NOT NULL DEFAULT 0, owner text NOT NULL DEFAULT ''
);
INSERT INTO shard_epochs(shard) SELECT generate_series(0,63) ON CONFLICT DO NOTHING;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS shard_epoch bigint NOT NULL DEFAULT 0;
ALTER TABLE events ADD COLUMN IF NOT EXISTS reason text;
CREATE INDEX IF NOT EXISTS oldest_ready ON runs(tenant,available,id) INCLUDE(shard) WHERE state='pending';
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS request_key text;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS request_body bytea;
CREATE UNIQUE INDEX IF NOT EXISTS submission_key ON jobs(tenant,request_key);
