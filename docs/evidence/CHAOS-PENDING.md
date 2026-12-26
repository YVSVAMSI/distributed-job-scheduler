# Chaos evidence pending

Historical summary [from commit e0d1e9c, raw log not retained](../chaos.txt). No new process-killing chaos workload was approved or run for this revision. The older summary predates shard epochs and strict manifest and rejection checks. It cannot validate them.

## Reproduction after approval

Use an isolated Unix development machine. Supply DATABASE_URL as a libpq keyword DSN for a disposable PostgreSQL database with schema creation privileges. Install the Go toolchain, Python, etcd, psql and a Toxiproxy server. From the repository root run

```sh
TOXIPROXY="$PWD/.local/bin/server" bash scripts/measure.sh chaos
```

This starts local processes, kills the scheduler leader and a worker, pauses another worker and interrupts a gRPC endpoint. It writes docs/evidence/chaos.txt and retains local logs, the manifest and the test schema. Review them before committing any results.

The expected header contains the revision, command, UTC, OS, CPU, RAM, database version, process counts, pool size, Go version and workload invocation. The workload prints the submitted count, signal targets, partition, resume, elapsed time, throughput and the checker fields below.

```text
expected runs invalid missing_jobs manifest_missing expired stale_rejected p99_ms deadline
```

A passing result requires matching submitted IDs and results, no invalid or missing runs, a recorded lease expiration, a lower-token rejection and completion within the recovery deadline. Confirm the successful exit status. An absent file is not evidence of a pass.
