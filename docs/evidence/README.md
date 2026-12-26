# Verification record

The files in this directory are command output except for this index and the pending chaos notice. The hashes point to the measured source tree. A generated file cannot contain the hash of its own eventual commit. Measurement wrappers and evidence were added after the source they measured.

| Record | How to reproduce |
|---|---|
| [Tests and race detector](tests-3493415.txt) | Set TEST_DATABASE_URL to a disposable keyword DSN and run `make evidence`. The filename tracks the checked-out commit. |
| [Configuration](config.txt) | Run `bash scripts/config-evidence.sh` for the settings in the current revision. |
| [Smaller run](3000.txt) and [larger run](10000.txt) | Run the Command line in the corresponding log from the repository root. |
| [Storage probe](storage.txt) | Run the recorded command with several GB free. It uses a transaction and rolls back the fixture. |
| [Chaos status](CHAOS-PENDING.md) | Follow the approval instructions before running any process-killing workload. |

For measurements, use a disposable local database. Supply credentials via DATABASE_URL in PostgreSQL keyword format. Credentials are excluded from logs. Keep Python assertions enabled. Run `python3 scripts/verify-evidence.py` on the evidence checkout with full Git history to check that the measured application source still matches and that the README table matches the raw output. New runs overwrite their corresponding logs and will generally produce different timings.

The throughput logs identify the configured process counts. They cover HTTP submission, scheduling, gRPC dispatch, database completion and polling. The checker runs separately after the timer stops. No process failures are injected in benchmark mode. The teardown stops only processes started by that invocation.
