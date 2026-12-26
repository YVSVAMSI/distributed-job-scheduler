# Architecture and failure model

```mermaid
flowchart LR
    U[Client] -->|HTTP| A[API]
    A -->|Submit, cancel, query| P[(PostgreSQL)]
    S[Scheduler replicas] <-->|Election, membership, 64 owners| E[(etcd)]
    W[Worker replicas] -->|Register endpoints| E
    S -->|Materialize, claim, recover| P
    S -->|gRPC ticket with run ID and token| W
    W -->|Start, renew, commit effect| P
    C[Offline checker] -->|Read snapshot| P
    M[Prometheus] -->|Scrape| A
    G[Grafana] --> M
    A & S & W -->|OTLP| J[Jaeger]
```

## Guarantees and limits

- **Delivery.** This is an at-least-once execution model with bounded retries. Within budget the scheduler redelivers after an expired lease. Progress depends on PostgreSQL, etcd, working connections, fair polling and available workers. Even a dispatch lost before execution consumes an attempt when its lease expires. A run can therefore reach the dead state without a successful handler invocation. Cancellation also stops delivery.
- **Effects.** Each run ID is a primary key in the effects table. A successful completion commits the run and the effect atomically. An obsolete token, obsolete shard epoch, expired lease or terminal state blocks the write. An external side effect can occur before a process dies. The destination must deduplicate by run ID and, when overwrites matter, enforce fencing independently.
- **Ownership.** Shard epochs fence stale schedulers after a committed transfer. The run fencing token changes on each claim, including retries under an unchanged owner. A scheduler can still act between membership expiry and the database transfer. The actual handoff boundary is the PostgreSQL commit.
- **Availability.** The default lab runs a single PostgreSQL server and a single etcd member. The [separate recovery lab](operations.md) exercises manual PostgreSQL failover and etcd failover through loss and restoration of quorum. It assumes a caught-up standby, a stopped primary and supervised service restarts. The live transfer fixture changes scheduler membership on a healthy etcd member. [Local process-failure verification](evidence/CHAOS-dcbca60622d19882afb7c45d7cabf5290a689308.md) covers scheduler and worker faults with healthy storage.

## What survives a crash

Submission commits the job and its one-time run together. A scheduled job stores its next instant instead. A UUID's first byte modulo 64 determines its shard. Dispatch sends only a run ID, a token and trace context. The worker reads the payload from the database.

1. An etcd session registers each process. Scheduler candidates campaign under a common prefix. The winner first records changes in PostgreSQL and then publishes a leased JSON array of owners and epochs using a transaction that checks its election key's creation revision. Rendezvous hashing picks one scheduler per shard. A lost session causes process exit. A supervisor can restart it.
2. Every scheduler polls the map and worker registrations. An old scheduler may briefly act on a stale map. The claim checks shard and epoch together, taking a shared lock on the matching generation. Global maintenance loops also use database coordination so a single unavailable leader cannot strand cron cursors or leases indefinitely.
3. The claim statement locks a tenant and a pending row with `SKIP LOCKED`, reserves the next tenant slot, increments the attempt and token, then returns the ticket. The claim releases its locks before the worker RPC. A duplicate ticket can make the leased-to-running transition only once.
4. A worker renews every third of the lease. PostgreSQL evaluates lease times. Heartbeats, failures and completion check state, token and shard epoch. A completion locks the run before examining the current token, checks expiry again, then commits the result, state and audit event together. It logs rejections in a committed transaction. An expired lease alone suffices to refuse a result before another worker claims it.
5. If dispatch or its acknowledgement disappears, the lease remains recoverable. Reapers lock up to 256 expired rows. Retry delay is 100 ms times 2 to the power of the previous failure count, capped at exponent 9, with a 0.5–1.5 multiplier. Exhaustion produces `dead`. Explicit worker overload before execution refunds the attempt and preserves the increased token.
6. Cancellation clears the cron cursor and revokes unfinished runs. It cannot undo an already committed effect. Dependency edges point to existing one-time jobs of the same tenant. This prevents cycles by construction. All parents must succeed. A dead or cancelled parent cancels blocked descendants on subsequent maintenance passes.

## Scheduling and overload

The five-field cron parser evaluates IANA time zones. The cursor and inserts share a transaction under a job lock. A unique job and absolute instant pair protects against duplicate materialization. A spring gap has no occurrence. A fall fold has two distinct UTC instants. Catch-up emits at most 64 per transaction. The once policy coalesces at the oldest missed instant. Skip allows a grace period under one minute and advances to the next future instant.

Tenants compete by least recently served time. Within a tenant, a run that has waited AGING_WINDOW since its available timestamp ties the highest priority (9). The default is 30s. The oldest eligible aged run wins, with ties broken by run ID. Otherwise highest priority wins, followed by availability and ID. Consequently a newer arrival cannot overtake an aged job on the same scheduler. An aged head runs at the next successful claim for that tenant and shard set, subject to dispatch capacity. Older backlog, throttling, lock contention, unavailable owners and retries preclude a universal wall-clock start guarantee. After the aging window, a continuously eligible head with no older competitor can be chosen on the next successful opportunity for that tenant. TestTenantBacklog checks a start within the window plus a claim cycle with two tenants and available capacity. This bound depends on those fixture conditions. See [the actual claim plan](claim-plan.txt) for both ordered index probes. Eligible tenants compete independently of backlog size. A tenant at its rate limit is skipped until its next slot. Set its rate in claims per second with, for example, `UPDATE tenants SET rate=50 WHERE name='lab'`. The default is 10,000. The scheduler limits outstanding RPCs, staggers sends by 1–20 ms and backs off on refusal. Workers bound their concurrent handlers.

The ready partial index excludes completed history. The lateral lookup still visits eligible tenants and may filter many unowned shards. Large active tenant counts, a very skewed backlog, repeated worker saturation and millions of simultaneously due cron definitions need additional load tests. A next step would be per-shard tenant queues and batched cron materialization. Today each scheduler ticks one cron definition per maintenance loop.

## Alternatives and limits

- A lease lets another process make progress. Its previous holder can still wake up. A fencing token makes that holder's writes distinguishable. PostgreSQL enforces the decision at the effect boundary.
- Kafka can buffer dispatches, but offsets alone cannot atomically enforce future scheduling, parent success, cancellation and changes to a PostgreSQL result. Direct gRPC keeps one recovery path. At larger scale a transactional outbox could feed a broker.
- PostgreSQL alone can safely coordinate claims. etcd adds a shared ownership view and leased membership to reduce redundant polling. This implementation uses etcd's session and election primitives to keep the earlier Raft KV project independent.
- Execution may repeat after a crash. The unique effect key is the run ID and remains stable across attempts. An external sink must atomically deduplicate that key and enforce fencing where appropriate. A payment provider that cannot do this needs reconciliation. Without an Idempotency-Key header, resubmitting creates a new definition. With a key, the unique tenant and key pair serializes simultaneous submissions. Replays of the same JSON bytes return the original ID. A different valid body conflicts, including changes in whitespace. Request bytes remain with the job for its lifetime. This provides submission deduplication separately from at-least-once execution and run-ID effect deduplication.
- Liveness assumes storage survives, coordination recovers, workers have capacity and the attempt budget lasts. The lab uses one PostgreSQL server and one etcd member. Production needs durable replicas, restore testing, network isolation, authenticated callers, tenant authorization, encrypted transport, secret management, retention and rolling schema migrations.

## Shard handoff

PostgreSQL stores a durable owner and epoch per shard. The elected leader serializes ownership changes, increments only moved epochs and verifies the etcd election revision before committing. It then publishes the pairs with a second leadership check. A failed publication can delay dispatch until a retry. Old pairs already fail closed at the database. Use a unique scheduler ID per live instance.

Claims share-lock the matching epoch row in the SKIP LOCKED statement. This orders a claim against a committed ownership transfer. Old schedulers cannot claim moved shards using an obsolete map. Completion holds the same lock through effect insertion. Old leases stop renewing and expire for recovery. An interrupted attempt consumes retry budget. Run-level fencing remains the final safety net for competing attempts within an epoch.

The separate deterministic transfer test drives two scheduler claim loops with deterministic ownership snapshots against real PostgreSQL. It isolates the map handoff from etcd timing. The benchmark exercises live etcd elections. There is no cross-store atomic commit or independent per-shard etcd lease.

## Operational observations

The scheduling histogram counts first starts across retained runs. The existing p99 gauge covers the recent interval. The rejection counter counts all rejected completion and failure events, including same-token expiry and cancellation. The checker counts lower-token events for its minimum threshold. History deletion can reset database-derived counters. Each metrics scrape aggregates stored history, so monitoring cost grows with retention.

A backend error can roll back an attempted report before an audit record commits. The checker reasons over recorded events and the supplied manifest. It cannot prove that every network request reached the database or that a missing cron instant was ever materialized.

Migrate before starting the new binaries and drain older schedulers and workers first. The etcd map encoding changed. Reusing a mixed-version cluster can bypass checks in older code. Configuration and timing constants are captured in [the settings record](evidence/config.txt). The [historical race log](evidence/tests-3493415.txt) includes a worker pause. The [latest SIGSTOP repeats](evidence/zombie-repeat-dcbca60622d19882afb7c45d7cabf5290a689308.txt) also passed.

### Live ownership observation

[Live shard transfer](evidence/shard-transfer-live.txt) starts the same isolated etcd member as the benchmark and runs two scheduler processes with normal membership, elections, publication and database reaping. With no worker registered, the test drives the production claim method inside each scheduler over a pipe. It holds the initial routing snapshot for a stale retry and calls the store's worker methods directly. This separates epoch validation from gRPC timing.

The join measurement spans the start of the last confirmed all-A observation through agreement of all database epochs and the split etcd map. The removal measurement starts immediately before requesting lease revocation and ends when both stores show B everywhere. The maximum is a conservative upper bound on an ownership gap, including polling and request latency. It measures a clean membership transition with a healthy etcd member. It does not measure worker dispatch time or waiting for a disconnected session to expire.

## Verification boundaries

| Scenario | Evidence and scope |
|---|---|
| Live etcd membership change | [Scheduler join and explicit session revocation](evidence/shard-transfer-live.txt) exercise a real election, map change, expired run reclamation and stale-epoch rejection. Only scheduler membership changes. |
| Deterministic database faults | [Controlled snapshots](../epoch_test.go) exercise stale scheduler claims. [Store tests](../store_test.go) cover expiry before reclaim and corrupted audit records. The live transfer also controls exactly when claims and completions are attempted. |
| Live process kill or partition | The [verified local workloads](evidence/CHAOS-dcbca60622d19882afb7c45d7cabf5290a689308.md) killed a scheduler leader and worker, paused and resumed a worker and interrupted gRPC through Toxiproxy. Diagnostic timestamps were offset while the host clock remained unchanged. |
| HTTP deployment path | The [Compose](evidence/compose-smoke.txt) and [kind](evidence/k8s-smoke.txt) smoke runs exercise retry, dependency ordering and cron cancellation. Only the isolated local topology was tested. |
| Throughput | [Matched native reruns and controls](evidence/REGRESSION-NOTE.md) measure a short local workload. The [million-job simultaneous dispatch experiment](evidence/spike.txt) releases all runs at one timestamp and drains through bounded workers. The [sustained run](evidence/sustain.txt) uses a separate preloaded queue. |
| Infrastructure recovery | [Cron interruption, etcd quorum loss, standby promotion and backup restore](evidence/recovery-current.txt) exercise separate local processes. These drills require operator intervention. |
| Telemetry | [Jaeger and Grafana](evidence/telemetry-current.txt) verify a linked trace and data returned for each configured panel. |
| Tenant isolation | [Five million pending runs](evidence/fair.txt) competed with one low-priority HTTP submission. Only the smaller tenant needed to complete. The [claim plan](evidence/live-plan.txt) used the same fixture during loading and rolled back the update. |

The spike and fairness fixtures ran on the original scheduler revision identified in each log. They shared one host with other verification work and did not measure isolated capacity. The optional PREPARE_CLAIMS=on path prepares the existing claim SQL once through database/sql. The default preserves per-query planning after a timeout on the HTTP benchmark. The grants and aging window are still parameters on every invocation. The prepared claim regression test changes epochs between executions. PostgreSQL chooses whether to reuse a generic plan. No throughput difference can be attributed solely to statement reuse from these mixed workloads.

The recorded HTTP benchmark SHA names the scheduler and benchmark driver source. Later commits add scripts, verification records and documentation. The verification script checks those source paths against that revision. Raw measurements cannot include the Git hash of a commit that contains those same bytes.
