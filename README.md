# Distributed Job Scheduler

Submit one-time or recurring jobs over HTTP. Go schedulers use etcd for shard ownership, PostgreSQL for durable claims and gRPC to dispatch work. A worker can execute a task more than once after failover. Only a live attempt with the current fencing token can commit its result.

[Architecture diagram and design](docs/design.md) · [Invariant checker](docs/checker.md) · [Bugs I hit](docs/bugs.md) · [Interview walkthrough](docs/interview.md) · [Test output](docs/tests.txt)

## Run the stack

Docker Compose starts PostgreSQL 16, etcd, three schedulers, three workers, an API and the observability stack. Use a local, trusted development machine. The lab uses plaintext RPC, demo database credentials and an unauthenticated API.

```sh
docker compose up --build -d
docker compose ps
curl -fsS http://localhost:8080/metrics
python3 scripts/smoke.py
```

The smoke test submits a parent that fails once, waits for its child to finish and checks cron cancellation. [Grafana](http://localhost:3000/d/scheduler/distributed-scheduler) shows queue depth, p99 lag and lease expirations. [Prometheus](http://localhost:9090) scrapes every five seconds. In [Jaeger](http://localhost:16686), select scheduler-api and open a trace to see dispatch and execution across attempts. Allow a few seconds for export. Stop with `docker compose down`. Named volumes retain data.

## Try a job

```sh
curl -sS http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"tenant":"lab","priority":7,"max_attempts":5,"payload":{"text":"invoice-42","duration_ms":8000,"fail_first":1}}'
```

Use the returned UUID as JOB_ID. The first attempt fails deliberately. The next outlives the default five-second lease and must renew it.

```sh
curl -sS "http://localhost:8080/jobs/$JOB_ID"
curl -sS http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"tenant":"lab","cron":"30 2 * * *","timezone":"Europe/Berlin","missed":"catchup","payload":{"text":"daily"}}'
curl -i -X DELETE "http://localhost:8080/jobs/$JOB_ID"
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

## Kill nodes during execution

The native lab needs Go 1.27.5, PostgreSQL 16 tools including pg_config, etcd, Python 3, a C compiler for the race detector and a Unix host. On this workspace the script can reuse the sibling raftkv project's Go and etcd binaries. The project builds independently when those tools are on PATH.

```sh
scripts/lab.sh
# To include a network partition, install Toxiproxy locally once
mkdir -p .local/bin
GOBIN="$PWD/.local/bin" CGO_ENABLED=0 go install github.com/Shopify/toxiproxy/v2/cmd/server@v2.12.0
scripts/lab.sh --toxiproxy .local/bin/server
```

The script creates a private socket-only database, runs vet and the race suite, builds the binary and starts all roles on loopback. After 90 of 120 tasks start, the harness kills the elected leader and a seeded random worker, pauses another worker for three seconds and optionally disables a survivor's gRPC proxy for 1.7 seconds. It offsets diagnostic worker timestamps by ±2 hours without changing the system clock. Lease authority stays in PostgreSQL. It resumes the worker, waits for recovery and checks every submitted ID and result. Use `--seed 42` to vary worker selection. The 1.2-second run lease is shorter than the 1.6-second tasks. The fault workload allows 20 attempts.

Look for `invalid=0 missing_jobs=0`. Lease expirations can exceed the job count because an unavailable worker may receive additional dispatches before its membership expires. A separate SIGSTOP test forces a stale result even when a random run misses the race. Logs and submitted IDs remain in `.local/demo_*`. The lab stops its private database and prints the retained temporary directory.

## Measurements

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

## Development

Use a local PostgreSQL role with permission to create schemas. Native tests and the demo take keyword DSNs. Tests create and drop their own schemas. Plain go test skips database tests if TEST_DATABASE_URL is absent. The make target requires it.

```sh
export DATABASE_URL='host=127.0.0.1 dbname=postgres user=postgres sslmode=disable'
export TEST_DATABASE_URL="$DATABASE_URL"
make test
make demo
```

For manual processes run `./scheduler migrate` first. Set ETCD_ENDPOINTS to the comma-separated etcd endpoints. Run `./scheduler api`, `./scheduler scheduler` and `./scheduler worker` in separate terminals. Use unique NODE_ID values and reachable worker ADVERTISE addresses. LISTEN defaults to :8080 for the API and :9000 for workers. DB_POOL defaults to 4 per process, SLOTS to 32 and LEASE_MS to 5000. Set OTEL_EXPORTER_OTLP_ENDPOINT for OTLP over HTTP. The gRPC sources and generated files live in [rpc](rpc).

## Kubernetes on kind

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

Both Compose and kind passed the smoke test. This is a single-host demonstration. The design document covers the remaining production risks and rejected alternatives.
