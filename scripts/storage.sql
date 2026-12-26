-- Disposable storage and index probe. Never points the application at the fixture.
\set ON_ERROR_STOP on
\timing on
BEGIN;
CREATE SCHEMA scheduler_storage_probe;
SET LOCAL search_path=scheduler_storage_probe;
\ir ../schema.sql
INSERT INTO jobs(tenant,schedule) VALUES('archive','* * * * *') RETURNING id AS job \gset
-- Synthetic historical rows, no simulated execution or history events.
ALTER TABLE runs DISABLE TRIGGER audit;
INSERT INTO runs(job_id,scheduled_for,available,tenant,state,attempt,fencing_token,started,finished)
SELECT :'job',at,at,'archive','done',1,1,at,at
FROM (SELECT now() - n * interval '1 minute' AS at FROM generate_series(1,10000000) n) t;
SET CONSTRAINTS ALL IMMEDIATE;
ALTER TABLE runs ENABLE TRIGGER audit;
INSERT INTO runs(job_id,scheduled_for,available,tenant) VALUES(:'job',now(),now(),'archive');
ANALYZE runs;
SELECT count(*),pg_size_pretty(pg_total_relation_size('runs')) FROM runs;
EXPLAIN (ANALYZE,BUFFERS) SELECT id FROM runs WHERE tenant='archive' AND state='pending' AND available<=now() ORDER BY priority DESC,available,id LIMIT 1 FOR UPDATE SKIP LOCKED;
ROLLBACK;
