# Bugs I hit

## PostgreSQL connection exhaustion

The first 10-scheduler, 10-worker benchmark failed during submission. PostgreSQL reported too many clients. Eight connections per process allowed 168 across those processes and the API alone. I lowered the default to four and exposed DB_POOL. The 24-process benchmark used three each. Budget connections across all replicas, including maintenance and administrative traffic.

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
