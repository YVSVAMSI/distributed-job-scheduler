# Bugs I hit

## PostgreSQL connection exhaustion

A previous benchmark failed during submission when PostgreSQL reported too many clients. The original error log was not retained. The pool is now configurable via DB_POOL. The [smaller](evidence/3000.txt) and [larger](evidence/10000.txt) runs record their process counts and limits. Budget connections across all replicas, including maintenance and administrative traffic.

## A paused process can miss the completion race

The original chaos run recorded zero stale completion attempts. On resume an overdue heartbeat could fire first and abort the handler. The worker now checks the monotonic task deadline before another renewal. Finished work attempts a fenced commit. The deterministic subprocess test also pauses one writer, reclaims the run, commits a replacement and resumes the first writer.

## Two clients interpreted the same DSN differently

Go's PostgreSQL driver accepted a direct search_path setting. The psql observer rejected it after submission. Passing options=-csearch_path=... made both clients observe the same isolated schema.

## Error handling in negative tests

Adding a job join to check result text made an unqualified created column ambiguous. A positive checker test caught the SQL failure. The negative tests now require the specific invariant error so a broken query cannot masquerade as successful corruption detection.

## Importing Docker images into kind

A multi-platform image import failed with a missing content digest. Saving only the host platform and loading that archive worked. During initial startup the migration Job retried while the database volume was being provisioned. API readiness stayed false until the schema was queryable.

## Stale failure reports returned success

TestStaleFailure reproduced a nil error after another attempt reclaimed the run. The guarded update matched no rows. Both result paths now lock the run, inspect the affected count and commit a rejection event before returning sql.ErrNoRows.

## A cached shard map outlived reassignment

Run tokens protected results but a previous scheduler could still claim a pending run. The handoff tests hold the old map across a transfer. Epoch checks now fence claims and completion, and stale heartbeats cannot keep invalid work leased indefinitely.

## Priority starvation

Both aging tests first selected the newer high-priority job. Giving aged jobs a separate oldest-first index probe removed that bypass while preserving normal priority for fresh work.

## Defensive dependency validation

The creation API normally generates a fresh child ID. With a test trigger inserting a back-edge, submission accepted a cycle. A recursive traversal of candidate parents now checks for the child before writing any dependencies. The transaction rolls back on rejection. Direct database writes outside this API are outside the guard.

## Concurrent submission retries

Concurrent keyed POSTs initially all created distinct definitions. A unique index now serializes competing inserts and the loser reads the original request in a fresh statement snapshot. The duplicate completion test separately verified the existing run-ID uniqueness guard.

## Missing identity and rejection evidence

Equal aggregate counts could hide a substituted job ID. A successful run without a single stale write could also pass. The flag tests check both cases with valid and invalid fixtures. The fault harness now requires evidence of an actual lower-token rejection.

## Trace identity

The exporter test found the original parent links intact but the submit span had a placeholder run ID and no returned job ID. It now records the job UUID after submission. The test checks parentage across a real loopback gRPC call and verifies the resulting database effect.

## Verification fixtures

The first secure smoke attempt used the same path for the compiled binary and the scheduler certificate directory. Directory creation failed before service startup. The binary now has a separate filename. The [secure retry](evidence/secure-smoke.txt) exercises a valid job and rejected callers.

The [second Grafana run](evidence/telemetry-empty-frame.txt) exposed an empty data frame during startup. Grafana could return a frame before Prometheus had enough samples to evaluate the lease increase. The harness indexed an empty list. It now retries within a bounded startup window and requires a non-null sample for each panel. The [repeat transcript](evidence/telemetry-current.txt) retains the observed series.

The [etcd read timeout](evidence/recovery-current.txt) is deliberate. The drill requires a failed linearizable read during quorum loss, then verifies recovery. The backdated yearly cron fixture makes its scheduling lag unsuitable as a performance measurement.

## Plan reuse during HTTP admission

The preloaded drain ran successfully using a prepared claim statement. On a new schema receiving live submissions, the first [small trial](evidence/prepared-http/3000-rerun-1.txt) had much higher start lag than [its repeat](evidence/prepared-http/3000-rerun-2.txt). The [larger trial](evidence/prepared-http/10000-rerun-1.txt) accepted the submissions and exceeded the original completion wait. The second large prepared trial was never started. The harness shut down its temporary database. No execution plan from the slow session was captured. A generic plan chosen for changing queue statistics is a hypothesis, not a confirmed root cause.

Default schedulers keep per-call planning. Set PREPARE_CLAIMS=on only after profiling a representative workload. The original claim SQL, locks, token guards, retry deadlines and completion path are unchanged. The separate fresh-schema HTTP logs use the default path.

## Epoch test and tenant slots

The new prepared-statement test originally attempted claims in immediate succession. With a warm plan, a second request could legitimately see a tenant still throttled. The [unpaced fixture](evidence/epoch-fixture-before.txt) failed before the epoch change. The test now waits on PostgreSQL time through the tenant's next slot before probing, including the negative claim. This ensures rate limiting cannot satisfy the stale-epoch assertion. The [repetitions](evidence/epoch-fixture-after.txt) use the same claim and fencing assertions. Reproduce with `bash scripts/private-db.sh go test -count=8 -v -run 'TestClaimPlanSelection|TestPreparedClaimEpoch' .`.
