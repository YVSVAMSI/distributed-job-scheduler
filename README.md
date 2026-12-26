# Distributed Job Scheduler

A Go service that schedules one-time and recurring jobs across a cluster of workers. PostgreSQL rejects writes from expired workers. Schedulers recover unfinished runs while retry budget remains.

[Live handoff](docs/evidence/shard-transfer-live.txt) · [Tests, trace and claim plan](docs/evidence/tests-54cfa8a.txt) · [How to verify the results](docs/evidence/README.md)

[Architecture](#architecture) · [Performance](#performance) · [Quick start](#quick-start) · [Reproduce the failure test](#reproduce-the-failure-test) · [Design decisions](docs/design.md)

## Performance

### Queue drainage and fairness

| Experiment | Result | Raw evidence |
|---|---|---|
| 1,000,000 jobs due at the same instant | All completed in 866.012 s at 1,154.72 completions/s. p99 first start was 851,330.16 ms. No missing jobs, invalid runs or expired leases. | [Spike](docs/evidence/spike.txt) |
| 5,000,000 pending priority-9 runs for one tenant | A second tenant submitted a priority-0 job over HTTP. It started in 424.449 ms and committed one effect. The experiment stopped after that effect. | [Fairness](docs/evidence/fair.txt) |
| 3,150,000 pending runs during loading | The full guarded claim took 17.891 ms in one rolled-back execution, including the audit trigger. | [Query plan](docs/evidence/live-plan.txt) |

The spike and fairness tests used revision `8e0696a` on one shared Mac. PostgreSQL loaded the queues directly with auditing enabled. The spike synchronized eligibility, then bounded concurrency spread starts over the drain period. This measures recovery from a large queue, without a low-latency guarantee. [Database samples](docs/evidence/resources.txt) cover part of the run. One metrics scrape with five million pending runs took 2,623.88 ms.

The scheduler can prepare the same claim SQL for reuse with `PREPARE_CLAIMS=on`. This remains opt-in after a [10,000-job HTTP timeout](docs/evidence/prepared-http/10000-rerun-1.txt). [Scale methodology](docs/evidence/README.md) explains the different timing boundaries and workloads. These experiments do not isolate the performance impact of statement preparation.

### Sustained completion throughput

With prepared statements enabled, two schedulers and six workers drained 200,000 preloaded runs per experiment with zero-duration handlers. Both offline checks found zero missing or invalid runs.

| Tenants | Average over complete 10 s windows | Full drain through final poll | p99 scheduled-to-start | Transcript |
|---:|---:|---:|---:|---|
| 4 | 2,182.70/s over 90 s | 1,984.23/s over 100.795 s | 97,218.18 ms | [Four tenants](docs/evidence/sustain-four.txt) |
| 8 | 1,781.00/s over 110 s | 1,659.10/s over 120.547 s | 118,140.55 ms | [Eight tenants](docs/evidence/sustain.txt) |

[Window calculation](docs/evidence/extended-verification.txt) uses database finish times from the first completion and excludes only the final partial bucket. Full drainage includes worker registration and polling. Scheduled-to-start lag includes queue preparation. Rates varied between windows and the full-drain averages stayed below 2,000/s. These are local backlog experiments, not a sustained HTTP arrival test.

### HTTP submission through completion

These runs use the default unprepared claim path. The [trial notes](docs/bugs.md) document the timeout and why the preloaded results should be interpreted separately.

| Submitted jobs | Schedulers + workers | Elapsed | Throughput | p99 start delay | Raw output |
|---:|---:|---:|---:|---:|---|
| 3,000 | 10 + 10 | 2.265 s | 1324.8 jobs/s | 230.73 ms | [Run 1](docs/evidence/3000-rerun-1.txt) |
| 3,000 | 10 + 10 | 1.997 s | 1502.0 jobs/s | 305.43 ms | [Run 2](docs/evidence/3000-rerun-2.txt) |
| 10,000 | 12 + 12 | 6.535 s | 1530.2 jobs/s | 154.11 ms | [Run 1](docs/evidence/10000-rerun-1.txt) |
| 10,000 | 12 + 12 | 7.939 s | 1259.6 jobs/s | 301.04 ms | [Run 2](docs/evidence/10000-rerun-2.txt) |

All four runs completed with zero missing IDs, invalid results or expired leases on [one Apple Silicon Mac](docs/evidence/machine.txt) using zero-duration handlers. See [methodology](#benchmark-methodology) and the [comparison with previous revisions](docs/evidence/REGRESSION-NOTE.md). The p99 measures time to the first worker start.

**Storage probe** · [PostgreSQL output and query plan](docs/evidence/storage.txt) show 10,000,001 rows occupying 2644 MB with indexes. A warm-cache lookup for one pending run amid synthetic history took 0.020 ms. This measures a single lookup. The [full claim plan in the race log](docs/evidence/tests-54cfa8a.txt) includes tenant selection, epoch validation and the guarded update.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|HTTP| A[Go API]
    A -->|Submit, query, cancel| P[(PostgreSQL)]
    S[Schedulers] -->|Claim due runs| P
    S <-->|Elections and shard map| E[(etcd)]
    S -->|gRPC run ID + token| W[Workers]
    W -->|Register endpoints| E
    W -->|Renew lease and commit result| P
    I[Invariant checker] -->|Audit history| P
```

**Live handoff.** In the [two-scheduler test](docs/evidence/shard-transfer-live.txt), B took over shard 2. PostgreSQL rejected A’s completion before its lease expired. A could no longer claim with its cached epoch. B reclaimed the same run and wrote one effect. After A’s membership lease was revoked, all 64 assignments agreed across both stores within 19.37 ms. The larger of the two observation bounds was 29.55 ms against a 5 s membership lease. These bounds include polling time.

**Two checks protect each result.** The scheduler elected through etcd assigns shards. A committed ownership change advances the shard epoch in PostgreSQL. A scheduler holding an old epoch cannot claim a run in that shard. The [claim statement](claim.go) verifies the epoch, locks eligible work with `SKIP LOCKED` and increments the run’s fencing token.

If a paused worker resumes after another attempt takes over, its token is obsolete. The [reporting transaction](store.go) checks the token, the current shard epoch, the running state and lease expiry on the database clock. A guarded update that matches no current attempt records a rejection if the transaction commits. A successful completion commits the demo effect with the run in one transaction.

**Execution can repeat.** The run ID deduplicates the local effect. External services must deduplicate that same ID. The [design](docs/design.md) describes the retry budget and conditions for progress.

### Scheduling and operations

| Concern | Implementation |
|---|---|
| Failover | [Leased etcd membership and rendezvous hashing](coord.go) redistribute shards when schedulers join or leave |
| Traffic spikes | [Tenant rate limits and priority aging](claim.go), bounded worker concurrency, jittered dispatch and backpressure |
| Retries | Renewable leases, exponential backoff with jitter, a per-job attempt budget and a terminal dead-letter state |
| Time and dependencies | [Timezone-aware cron](cron.go) handles skipped and repeated local times. Submission checks for cycles. A child waits for all parents to succeed |
| Observability | An [in-memory exporter](docs/evidence/tests-54cfa8a.txt) verifies the trace across submission, dispatch and execution. [Grafana configuration](deploy/dashboard.json) queries p99 delay, ready queue depth and expired leases |

**Aging.** Within a tenant and the scheduler’s eligible shards, runs waiting at least `AGING_WINDOW` (default `30s`) tie the highest priority. The oldest eligible aged run wins. This prevents newer arrivals from bypassing it. Queue length, rate limits and available workers still affect start time.

**Metrics.** The [metrics endpoint](observe.go) retains the existing `scheduler_*` series and adds the cumulative `scheduling_lag_seconds` histogram and `stale_fence_rejections_total`. The counter counts every recorded rejection, including expired leases and duplicate reports. Use `scheduler_lower_token_rejections_total` for the narrower comparison used by the [offline checker](docs/checker.md).

[Debugging notes](docs/bugs.md) describe connection budgeting, rejected failure reports and priority starvation. [Captured configuration](docs/evidence/config.txt) lists API limits, ports, workload settings and defaults.

## Quick start

Run the local cluster with Docker Compose. Python 3 is required for the smoke test.

```sh
git clone https://github.com/YVSVAMSI/distributed-job-scheduler.git
cd distributed-job-scheduler
docker compose up --build -d
curl -fsS --retry 15 --retry-connrefused --retry-delay 2 http://localhost:8080/metrics
python3 scripts/smoke.py
```

The [smoke test](scripts/smoke.py) submits a job that deliberately fails once, verifies its child starts only after the retry succeeds, then creates and cancels a cron schedule. Both the [clean Compose deployment](docs/evidence/compose-smoke.txt) and [existing kind cluster](docs/evidence/k8s-smoke.txt) passed that test. The transcripts cover the API path. A [separate live test](docs/evidence/telemetry-current.txt) retrieved the trace from Jaeger and queried every provisioned panel through Grafana. Browser rendering was not tested.

| Local service | What to inspect |
|---|---|
| [Grafana dashboard](http://localhost:3000/d/scheduler/distributed-scheduler) | Scheduling delay, queue depth and lease expirations |
| [Jaeger](http://localhost:16686) | Select `scheduler-api` and open a trace to follow a job across attempts |
| [Prometheus](http://localhost:9090) | Query `scheduler_queue_depth` or `scheduler_lag_p99_seconds` |

Stop the stack with `docker compose down`. Named volumes retain data.

### Submit a job

The demo handler can wait, simulate a failure and store text. The example deliberately fails on its first attempt. Repeat the POST unchanged to retrieve the same job ID. Repeat the GET to inspect progress.

```sh
JOB_ID=$(curl -fsS http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: invoice-demo' \
  -d '{"tenant":"lab","payload":{"text":"invoice","fail_first":1}}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
curl -fsS "http://localhost:8080/jobs/$JOB_ID" | python3 -m json.tool
```

<details>
<summary><strong>API reference, cron schedules and cancellation</strong></summary>

```sh
curl -fsS http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"tenant":"lab","cron":"30 2 * * *","timezone":"Europe/Berlin","missed":"catchup","payload":{"text":"daily"}}'
# Replace the placeholder with the UUID returned by the cron request
curl -i -X DELETE "http://localhost:8080/jobs/<cron-job-id>"
```

| Field | Meaning |
|---|---|
| tenant | Required, up to 128 bytes |
| at | RFC 3339 timestamp for a one-time job. Defaults to database time |
| cron, timezone, missed | Five fields, IANA zone default UTC, and once, skip or catchup. Omit at for cron |
| priority | 0–9, subject to aging within a tenant |
| max_attempts | 1–100, default 4 including the first attempt |
| depends_on | Up to 100 UUIDs for existing one-time jobs in the same tenant. All must succeed |
| payload | Demo handler waits duration_ms (up to a day), fails the first fail_first attempts, then stores text |

GET returns the definition and latest 100 runs. DELETE cancels future and unfinished work. Without an Idempotency-Key header, a new POST creates another definition. A key is scoped to its tenant. For valid submissions, the initial request returns HTTP 201, an identical byte-for-byte replay returns HTTP 200 with the same ID, and a changed body returns HTTP 409. Even whitespace differences count. See the [HTTP contract](docs/evidence/contract.txt), [concurrent request test](idempotency_test.go) and [recorded test output](docs/evidence/tests-54cfa8a.txt). The [loopback delivery example](scripts/delivery.py) uses a committed effect as an outbox record. The [lost acknowledgment test](docs/evidence/delivery.txt) sent two requests and recorded one effect at an independent receiver. The worker deliberately runs a bounded demonstration handler. To add real handlers, implement them in [dispatch.go](dispatch.go) and preserve the effect contract in [store.go](store.go). Use the run ID as the idempotency key across attempts.

</details>

## Reproduce the failure test

**Verified on [dcbca60622d19882afb7c45d7cabf5290a689308](docs/evidence/CHAOS-dcbca60622d19882afb7c45d7cabf5290a689308.md).** The SIGSTOP fencing test passed its verbose race run and all five repeats. Both local chaos runs completed all 120 jobs with zero invariant violations. The offline checker counted 13 stale rejections for seed 42 and 22 for seed 7. Both runs included a Toxiproxy partition.

[Three further local seeds](docs/evidence/chaos-series.txt) exercised the prepared scheduler with process faults and Toxiproxy. The [same seeds on the final default path](docs/evidence/chaos-final.txt) provide a separate check. The [infrastructure drill](docs/evidence/recovery-current.txt) interrupted cron materialization, removed etcd quorum, restored membership, promoted a caught-up PostgreSQL replica and checked a restored backup. Operators redirected clients and restarted services. [Recovery procedure and limitations](docs/operations.md).

The [earlier summary](docs/chaos.txt) is from commit e0d1e9c, raw log not retained. The verification above has separate lab and checker transcripts for each seed.

The native lab requires a Unix host with Go, a C compiler, Python, PostgreSQL tools and etcd. Follow the [fault injection instructions](docs/evidence/CHAOS-dcbca60622d19882afb7c45d7cabf5290a689308.md) only in an isolated environment where terminating test processes is permitted. The script kills the elected leader and a worker, pauses another worker and can interrupt gRPC with Toxiproxy. It alters diagnostic timestamps only. The host clock stays unchanged.

The harness passes `--manifest` to the [checker](docs/checker.md) so missing IDs fail even when counts match. For fault runs, `--expect-rejections` requires a lower-token rejection. A run with no observed stale writes cannot pass that check.

## Benchmark methodology

<details>
<summary><strong>Workload, latency definitions, storage fixture and reproduction commands</strong></summary>

The benchmark measures elapsed time from the start of concurrent HTTP submission through the final database poll observing all runs done. PostgreSQL measures delay from scheduled time to first worker start. The [workload settings](docs/evidence/config.txt) include the submission thread count and tenant distribution. These HTTP benchmarks use local processes with a single PostgreSQL instance and a single etcd member. The two workload sizes use different pool sizes. These short HTTP runs measure end-to-end throughput. The preloaded queue experiment measures sustained drainage separately.

The storage probe inserts synthetic historical rows with auditing disabled for that insertion, restores auditing, adds a pending row, analyzes the table and rolls back. It requires several GB of free disk. It does not exercise ten million executions or a simultaneous backlog of that size.

Supply a disposable PostgreSQL keyword DATABASE_URL with permission to create schemas. Use the same native dependencies as the lab. Each measurement prints the source revision, full command, hardware, process counts, pool size and database version. Run on a separate checkout to avoid replacing the committed evidence.

```sh
bash scripts/rerun.sh
bash scripts/measure.sh storage
```

The recorded SHA identifies the scheduler source used by the measurement wrapper. The retained reruns use the final scheduler source. Later verification and documentation commits are outside that measurement. [Verification script](scripts/verify-evidence.py) checks the retained output against the headline results.

</details>

## Development and deployment

<details>
<summary><strong>Run tests and individual Go services</strong></summary>

Use a local PostgreSQL role with permission to create schemas. Native tests and the demo take keyword DSNs. Tests create and drop their own schemas. The make target requires TEST_DATABASE_URL. Install etcd and Python on PATH for the live handoff test. Missing etcd causes an explicit skip. The command below excludes process suspension.

```sh
export DATABASE_URL='host=127.0.0.1 dbname=postgres user=postgres sslmode=disable'
export TEST_DATABASE_URL="$DATABASE_URL"
GOFLAGS='-skip=^TestZombie$' make evidence
make build
python3 scripts/verify-evidence.py
python3 scripts/verify-docs.py
```

Run verification from a checkout with full Git history. For manual processes run `./scheduler migrate` first. Set ETCD_ENDPOINTS to the comma-separated etcd endpoints. Run `./scheduler api`, `./scheduler scheduler` and `./scheduler worker` in separate terminals. Use unique NODE_ID values and reachable worker ADVERTISE addresses. LISTEN defaults to :8080 for the API and :9000 for workers. DB_POOL defaults to 4 per process, SLOTS to 32 and LEASE_MS to 5000. Set OTEL_EXPORTER_OTLP_ENDPOINT for OTLP over HTTP. The gRPC sources and generated files live in [rpc](rpc).

</details>

[Local Kubernetes deployment instructions](docs/kind.md) cover the kind cluster, application image, migration Job and smoke test. The smoke deployment used an isolated namespace on an existing cluster. The optional [worker autoscaler](deploy/worker-hpa.yaml) passed a [server dry run](docs/evidence/hpa.txt). The cluster lacked a resource metrics API, so live scaling was not tested. [Prometheus tests](docs/evidence/operations.txt) cover alert firing and recovery.

### Scope and trade-offs

The [local stack](compose.yaml) runs one PostgreSQL server and one etcd member. It uses demo credentials, plaintext gRPC and an unauthenticated HTTP API. Keep it on a trusted development machine. The [authenticated profile](docs/operations.md) enables mutual TLS and certificate-based tenant isolation. [Live requests](docs/evidence/secure-smoke.txt) exercised denial and success paths. This profile is opt-in. Production still requires secured storage and coordination, credential rotation, managed failover and capacity testing.

[Design and rejected alternatives](docs/design.md) · [Invariant checker guide](docs/checker.md) · [Failure analysis](docs/bugs.md) · [Engineering Q&A](docs/interview.md)
