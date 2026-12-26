# Auditing a recovery run

Use an isolated success-only cohort. The demo gives every execution its own PostgreSQL schema and writes the IDs returned by the API to `.local/<schema>/submitted.txt`. It compares that exact set with stored job IDs, checks the effect text, then runs the offline checker. A failed assertion or checker exits nonzero. Run Python without optimization so assertions remain enabled.

To recheck while that database is running, substitute the schema and deadline printed by the demo. The example assumes a keyword DSN without a previous search path.

```sh
export DATABASE_URL="$DATABASE_URL options=-csearch_path=demo_example"
EXPECTED="$SUBMITTED_COUNT" DEADLINE="$RECOVERY_DEADLINE" ./scheduler check --manifest .local/demo_example/submitted.txt --expect-rejections 1
```

The deadline comes from the database clock just after fault injection ends, with a 30-second recovery allowance. The checker reads a single SQL snapshot. Its default deadline of infinity omits the time bound. Supply the external expected run count, especially for cron jobs. Without a manifest the default is one.

| Evidence | Failure condition |
|---|---|
| Expected count, one-time job definitions, creation events and run rows | Counts disagree, a job lacks a run, an event has no run, or a run lacks creation evidence |
| Ordered lease events | Token sequence skips or repeats, or the final token disagrees |
| Running and done events | Accepted attempt lacks the highest issued token |
| Rejection records | Recorded current token disagrees with the lease history |
| Result row and payload | Missing effect, wrong token or wrong demo result |
| Terminal state and timing | Missing or multiple commits, early start, negative elapsed time or completion past deadline |

The stale counter includes only rejected attempts with a lower token. Same-token rejections include expiry, cancellation, duplicate completion and stale shard epochs. Inspect the reason column to distinguish them. A zero stale count fails the fault workload. The benchmark leaves the minimum at zero. The deterministic SIGSTOP test forces one lower-token completion and requires the rejection.

The checker assumes the database and audit trigger are trusted. It cannot reconstruct an unrecorded external request or infer a missing never-materialized cron occurrence without an independent expected schedule. It treats cancellations and exhausted retries as failures in this workload. Forensic queries include

```sql
SELECT seq, run_id, kind, token, current_token, reason, at
FROM events
WHERE run_id IN (SELECT run_id FROM events WHERE kind='rejected')
ORDER BY run_id, seq;

SELECT state, count(*), max(attempt) FROM runs GROUP BY state;
```

## Independent submission evidence

Pass --manifest with a nonempty whitespace-separated file of submitted job UUIDs. The checker verifies that every submitted ID has a done run, while the global audit validates all results and completion events in the same database snapshot. For one-time jobs EXPECTED defaults to the manifest length. For cron supply the expected occurrence count explicitly. Keep the original manifest independent of the database.

Use --expect-rejections N for a minimum count of rejected lower-token writes. Same-token expiry and unrelated cancellation rejections do not satisfy that requirement. The SIGSTOP harness requests at least one. A pass without this option makes no assertion that a stale request occurred. The printed manifest_missing count is separate from missing_jobs, which counts definitions with no run.
