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

## What survives a crash

Submission commits the job and its one-time run together. A scheduled job stores its next instant instead. A UUID's first byte modulo 64 determines its shard. Dispatch sends only a run ID, a token and trace context. The worker reads the payload from the database.

1. An etcd session registers each process. Scheduler candidates campaign under a common prefix. The winner publishes a leased JSON array using a transaction that checks its election key's creation revision. Rendezvous hashing picks one scheduler per shard. A lost session causes process exit. A supervisor can restart it.
2. Every scheduler polls the map and worker registrations. An old scheduler may briefly act on a stale map. The database serializes claims even during this overlap. Global maintenance loops also use database coordination so a single unavailable leader cannot strand cron cursors or leases indefinitely.
3. The claim statement locks a tenant and a pending row with `SKIP LOCKED`, reserves the next tenant slot, increments the attempt and token, then returns the ticket. No lock spans an RPC. A duplicate ticket can make the leased-to-running transition only once.
4. A worker renews every third of the lease. The database evaluates lease times. Heartbeats, failures and completion check state and token. A completion locks the run before examining the current token, checks expiry again, then commits the result, state and audit event together. It logs rejections in a committed transaction. An expired lease alone suffices to refuse a result before another worker claims it.
5. If dispatch or its acknowledgement disappears, the lease remains recoverable. Reapers lock up to 256 expired rows. Retry delay is 100 ms times 2 to the power of the previous failure count, capped at exponent 9, with a 0.5–1.5 multiplier. Exhaustion produces `dead`. Explicit worker overload before execution refunds the attempt and preserves the increased token.
6. Cancellation clears the cron cursor and revokes unfinished runs. It cannot undo an already committed effect. Dependency edges point to existing one-time jobs of the same tenant. This prevents cycles by construction. All parents must succeed. A dead or cancelled parent cancels blocked descendants on subsequent maintenance passes.

## Scheduling and overload

The five-field cron parser evaluates IANA time zones. The cursor and inserts share a transaction under a job lock. A unique job and absolute instant pair protects against duplicate materialization. A spring gap has no occurrence. A fall fold has two distinct UTC instants. Catch-up emits at most 64 per transaction. The once policy coalesces at the oldest missed instant. Skip allows a grace period under one minute and advances to the next future instant.

Tenants compete by least recently served time. Within a tenant, a run that has waited AGING_WINDOW since its available timestamp ties the highest priority (9). The default is 30s. The oldest eligible aged run wins, with ties broken by run ID. Otherwise highest priority wins, followed by availability and ID. Consequently a newer arrival cannot overtake an aged job on the same scheduler. An aged head runs at the next successful claim for that tenant and shard set, subject to dispatch capacity. Older backlog, throttling, lock contention, unavailable owners and retries preclude a universal wall-clock start guarantee. The two-tenant fixture checks the window plus one claim cycle under available capacity. See [the actual claim plan](claim-plan.txt) for both ordered index probes. A single large tenant shares the database with others and cannot reserve all future slots. Set its rate in claims per second with, for example, `UPDATE tenants SET rate=50 WHERE name='lab'`. The default is 10,000. The scheduler limits outstanding RPCs, staggers sends by 1–20 ms and backs off on refusal. Workers bound their concurrent handlers.

The ready partial index excludes completed history. The lateral lookup still visits eligible tenants and may filter many unowned shards. Large active tenant counts, a very skewed backlog, repeated worker saturation and millions of simultaneously due cron definitions need additional load tests. A next step would be per-shard tenant queues and batched cron materialization. Today each scheduler ticks one cron definition per maintenance loop.

## Alternatives and limits

- A lease lets another process make progress. Its previous holder can still wake up. A fencing token makes that holder's writes distinguishable. PostgreSQL enforces the decision at the effect boundary.
- Kafka can buffer dispatches, but offsets alone cannot atomically enforce future scheduling, parent success, cancellation and changes to a PostgreSQL result. Direct gRPC keeps one recovery path. At larger scale a transactional outbox could feed a broker.
- PostgreSQL alone can safely coordinate claims. etcd adds a shared ownership view and leased membership to reduce redundant polling. This implementation uses etcd's session and election primitives to keep the earlier Raft KV project independent.
- Execution may repeat after a crash. The unique effect key is the run ID and remains stable across attempts. An external sink must atomically deduplicate that key and enforce fencing where appropriate. A payment provider that cannot do this needs reconciliation. Without an Idempotency-Key header, resubmitting creates a new definition. With a key, the unique tenant and key pair serializes simultaneous submissions. Replays of the same JSON bytes return the original ID. A different valid body conflicts, including changes in whitespace. Request bytes remain with the job for its lifetime. This provides submission deduplication separately from at-least-once execution and run-ID effect deduplication.
- Liveness assumes storage survives, coordination recovers, workers have capacity and the attempt budget lasts. The lab uses one PostgreSQL server and one etcd member. Production needs durable replicas, restore testing, network isolation, authenticated callers, tenant authorization, encrypted transport, secret management, retention and rolling schema migrations.

## Shard handoff

PostgreSQL stores a durable owner and epoch per shard. A leader serializes ownership changes, increments only moved epochs and verifies the etcd election revision before committing. It then publishes the pairs with a second leadership check. A failed publication can delay dispatch until a retry. Old pairs already fail closed at the database. Use a unique scheduler ID per live instance.

Claims share-lock the matching epoch row in the SKIP LOCKED statement. This orders a claim against a committed ownership transfer. Old schedulers cannot claim moved shards using an obsolete map. Completion holds the same lock through effect insertion. Old leases stop renewing and expire for recovery. An interrupted attempt consumes retry budget. Run-level fencing remains the final safety net for competing attempts within an epoch.

The transfer test drives two scheduler claim loops with deterministic ownership snapshots against real PostgreSQL. It isolates the map handoff from etcd timing. The benchmark exercises live etcd elections. There is no cross-store atomic commit or independent per-shard etcd lease.
