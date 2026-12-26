# Distributed Job Scheduler

A Go service that schedules one-time and recurring jobs across a cluster of workers. It recovers interrupted jobs and prevents a worker that wakes up after losing its lease from overwriting a newer result.

**[120 of 120 jobs completed](docs/chaos.txt)** during a test that killed the scheduler leader and a worker, paused a second worker and cut the remaining worker’s gRPC connection. The system rejected **28 stale completions**. The [offline checker](docs/checker.md) verified one committed result per run.

[Architecture](#architecture) · [Performance](#performance) · [Quick start](#quick-start) · [Reproduce the failure test](#reproduce-the-failure-test) · [Design decisions](docs/design.md)

## Performance

| Experiment | Observed result | Evidence |
|---|---|---|
| 10,000 jobs across 12 schedulers and 12 workers | **1,117 jobs/s** with **184 ms** p99 scheduling delay and zero expired leases | [Benchmark output](docs/benchmark.txt) |
| 120 jobs under process and network failures | **6.97 s** from submission to observed completion, including fault injection. Zero missing or invalid runs | [Chaos log](docs/chaos.txt) |
| One ready run among 10 million synthetic history rows | **0.205 ms** for a warm-cache index lookup. The table and indexes occupied 2,578 MB | [PostgreSQL query plan](docs/storage.txt) |

All measurements come from a single Apple Silicon Mac. The throughput benchmark used zero-duration handlers to isolate scheduling overhead. The storage experiment measured a single lookup. [Methodology and commands](#benchmark-methodology) cover both experiments.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|HTTP| A[Go API]
    A -->|Submit, query, cancel| P[(PostgreSQL)]
    S[Schedulers] -->|Claim due runs| P
    S <-->|Election and 64 shards| E[(etcd)]
    S -->|gRPC run ID + token| W[Workers]
    W -->|Register endpoints| E
    W -->|Renew lease and commit result| P
    I[Invariant checker] -->|Audit history| P
```

**etcd coordinates ownership. PostgreSQL decides which attempt can commit.** If two schedulers briefly believe they own the same shard, they still compete for a row lock. The [claim query](claim.go) uses `FOR UPDATE SKIP LOCKED` to reserve a run and issue a monotonically increasing fencing token in one statement.

### When a worker comes back late

1. Worker A claims a run with token 7 and pauses long enough for its lease to expire.
2. Worker B reclaims the run with token 8 and commits its result.
3. Worker A resumes and submits token 7. The [completion transaction](store.go) checks the current token, run state and expiry using PostgreSQL’s clock. It rejects the write and records the attempt.

The [SIGSTOP test](store_test.go) forces this sequence with a real subprocess. Execution is **at least once**. The demo stores the effect and completion together, using the run ID as a unique key. An external service must also deduplicate by run ID to make retries safe.

### Scheduling and operations

| Concern | Implementation |
|---|---|
| Failover | [Leased etcd membership and rendezvous hashing](coord.go) redistribute shards when schedulers join or leave |
| Traffic spikes | [Tenant rate limits and priorities](claim.go), bounded worker concurrency, jittered dispatch and backpressure |
| Retries | Renewable leases, exponential backoff with jitter, a per-job attempt budget and a terminal dead-letter state |
| Time and dependencies | [Timezone-aware cron](cron.go) handles skipped and repeated local times. One-time jobs can wait for multiple parents to succeed |
| Observability | OpenTelemetry traces connect submission, dispatch and execution. Prometheus and Grafana track p99 delay, ready queue depth and expired leases |

**A bottleneck found during testing.** The first 20-process benchmark exhausted PostgreSQL connections. Eight connections per process allowed the API and execution processes to open 168 connections. Reducing the pool to four per process brought the budget down to 84. The rerun finished 3,000 jobs in 1.805 seconds. [Debugging notes](docs/bugs.md) cover this failure and the race that initially hid stale completions.

## Quick start

Run the local cluster with Docker Compose. Python 3 is required for the smoke test.

```sh
git clone https://github.com/YVSVAMSI/distributed-job-scheduler.git
cd distributed-job-scheduler
docker compose up --build -d
curl -fsS --retry 15 --retry-connrefused --retry-delay 2 http://localhost:8080/metrics
python3 scripts/smoke.py
```

The [smoke test](scripts/smoke.py) submits a job that deliberately fails once, verifies its child starts only after the retry succeeds, then creates and cancels a cron schedule. Both Compose and local Kubernetes passed this test.

| Local service | What to inspect |
|---|---|
| [Grafana dashboard](http://localhost:3000/d/scheduler/distributed-scheduler) | Scheduling delay, queue depth and lease expirations |
| [Jaeger](http://localhost:16686) | Select `scheduler-api` and open a trace to follow a job across attempts |
| [Prometheus](http://localhost:9090) | Query `scheduler_queue_depth` or `scheduler_lag_p99_seconds` |

Stop the stack with `docker compose down`. Named volumes retain data.

### Submit a job

This eight-second task must renew its five-second lease. The first attempt fails deliberately. Run the final command again to see the attempt count, fencing token and result change.

```sh
JOB_ID=$(curl -fsS http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"tenant":"lab","priority":7,"max_attempts":5,"payload":{"text":"invoice-42","duration_ms":8000,"fail_first":1}}' \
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
| priority | 0–9, highest first within a tenant |
| max_attempts | 1–100, default 4 including the first attempt |
| depends_on | Up to 100 UUIDs for existing one-time jobs in the same tenant. All must succeed |
| payload | Demo handler waits duration_ms (up to a day), fails the first fail_first attempts, then stores text |

GET returns the definition and latest 100 runs. DELETE cancels future and unfinished work. Retrying a POST creates another definition. The worker deliberately runs a bounded demonstration handler. To add real handlers, implement them in [dispatch.go](dispatch.go) and preserve the effect contract in [store.go](store.go). Use the run ID as the idempotency key across attempts.

</details>

## Reproduce the failure test

Run the native lab on a Unix host with Go 1.27.5, PostgreSQL 16 tools including `pg_config`, etcd, Python 3 and a C compiler. The [lab script](scripts/lab.sh) runs `go vet` and the [15 race-enabled tests](docs/tests.txt) before starting the cluster against a private PostgreSQL instance.

```sh
scripts/lab.sh
# To include a network partition, install Toxiproxy locally once
mkdir -p .local/bin
GOBIN="$PWD/.local/bin" CGO_ENABLED=0 go install github.com/Shopify/toxiproxy/v2/cmd/server@v2.12.0
scripts/lab.sh --toxiproxy .local/bin/server
```

The harness starts all roles on loopback. After 90 of 120 tasks start, it kills the elected leader and a seeded random worker, pauses another worker for three seconds and optionally disables a survivor's gRPC proxy for 1.7 seconds. It offsets diagnostic worker timestamps by ±2 hours without changing the system clock. Lease authority stays in PostgreSQL. It resumes the worker, waits for recovery and checks every submitted ID and result. Use `--seed 42` to vary worker selection. The 1.2-second run lease is shorter than the 1.6-second tasks. The fault workload allows 20 attempts.

Look for `invalid=0 missing_jobs=0`. Lease expirations can exceed the job count because an unavailable worker may receive additional dispatches before its membership expires. A separate SIGSTOP test forces a stale result even when a random run misses the race. Logs and submitted IDs remain in `.local/demo_*`. The lab stops its private database and prints the retained temporary directory.

## Benchmark methodology

<details>
<summary><strong>Workload, latency definitions, storage fixture and reproduction commands</strong></summary>

Single Apple Silicon Mac, local PostgreSQL 16.14, native Go processes and one etcd member. These are individual observations. They include HTTP submission by 12 Python threads through the final polling observation of all completed jobs. Lag is scheduled time to first worker start measured by PostgreSQL. The benchmark uses eight tenants and zero-duration handlers.

| Workload | Schedulers + workers | Completed | Elapsed | Jobs/s | p99 lag |
|---|---:|---:|---:|---:|---:|
| Initial benchmark after pool tuning | 10 + 10 | 3,000 | 1.805 s | 1,662 | 107.46 ms |
| [Larger benchmark](docs/benchmark.txt) | 12 + 12 | 10,000 | 8.951 s | 1,117 | 183.73 ms |
| [Chaos with Toxiproxy](docs/chaos.txt) | 3 + 3 initially | 120 | 6.974 s | 17.2 | 4,318.36 ms |

The recorded chaos run saw 170 expired leases, 28 rejected lower-token completions, zero missing jobs and zero invalid runs. All finished within 30 seconds of fault injection ending. The checker verifies one committed effect per run. The 10,000-job run had zero expirations. The two benchmarks used different pool sizes and workloads, so they do not establish a scaling curve. Sustained multi-thousand throughput remains unproven.

The [storage probe](docs/storage.txt) counted **10,000,001 runs** using 2,578 MB including indexes. With ten million synthetic historical rows and one pending row, the ready index lookup executed in 0.205 ms on a warm cache. The fixture disabled audit insertion for historical rows and rolled back. This measures storage and a single lookup, excluding the cost of executing those jobs, a full multi-tenant claim or ten million simultaneous pending jobs.

```sh
scripts/lab.sh --bench --nodes 10 --jobs 3000
DB_POOL=3 scripts/lab.sh --bench --nodes 12 --jobs 10000
# Use a disposable PostgreSQL database with several GB free for the storage probe
psql "$DATABASE_URL" -X -f scripts/storage.sql
```

</details>

## Development and deployment

<details>
<summary><strong>Run tests and individual Go services</strong></summary>

Use a local PostgreSQL role with permission to create schemas. Native tests and the demo take keyword DSNs. Tests create and drop their own schemas. Plain go test skips database tests if TEST_DATABASE_URL is absent. The make target requires it.

```sh
export DATABASE_URL='host=127.0.0.1 dbname=postgres user=postgres sslmode=disable'
export TEST_DATABASE_URL="$DATABASE_URL"
make test
make demo
```

For manual processes run `./scheduler migrate` first. Set ETCD_ENDPOINTS to the comma-separated etcd endpoints. Run `./scheduler api`, `./scheduler scheduler` and `./scheduler worker` in separate terminals. Use unique NODE_ID values and reachable worker ADVERTISE addresses. LISTEN defaults to :8080 for the API and :9000 for workers. DB_POOL defaults to 4 per process, SLOTS to 32 and LEASE_MS to 5000. Set OTEL_EXPORTER_OTLP_ENDPOINT for OTLP over HTTP. The gRPC sources and generated files live in [rpc](rpc).

</details>

<details>
<summary><strong>Deploy to Kubernetes with kind</strong></summary>

Use a dedicated cluster. The [manifest](deploy/kind.yaml) includes a PostgreSQL volume, ephemeral etcd, a migration Job, API and three replicas per execution role. Compose supplies the full observability stack. The commands below use an isolated kubeconfig and the platform-specific archive tested on Apple Silicon. Use linux/amd64 for x86 hosts.

```sh
mkdir -p .local
export KUBECONFIG="$PWD/.local/kubeconfig"
kind create cluster --name scheduler-lab --wait 90s
docker compose build api
docker compose pull postgres etcd
docker save --platform linux/arm64 local/scheduler:dev postgres:16-alpine quay.io/coreos/etcd:v3.6.5 -o .local/images.tar
kind load image-archive .local/images.tar --name scheduler-lab
kubectl --context kind-scheduler-lab apply -f deploy/kind.yaml
kubectl --context kind-scheduler-lab -n scheduler wait --for=condition=complete job/migrate --timeout=150s
kubectl --context kind-scheduler-lab -n scheduler rollout status deployment/api
kubectl --context kind-scheduler-lab -n scheduler port-forward svc/api 18080:8080
# In another terminal
python3 scripts/smoke.py http://localhost:18080
```

</details>

### Scope and trade-offs

The local lab runs one PostgreSQL server and one etcd member. It uses demo credentials, plaintext gRPC and an unauthenticated HTTP API. Keep it on a trusted development machine. Production deployment would require replicated storage, authentication, tenant authorization and encrypted transport.

[Design and rejected alternatives](docs/design.md) · [Invariant checker guide](docs/checker.md) · [Failure analysis](docs/bugs.md) · [Engineering Q&A](docs/interview.md)
