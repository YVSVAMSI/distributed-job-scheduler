# Verification record

Use a full Git checkout. Run `python3 scripts/verify-docs.py` and `python3 scripts/verify-evidence.py` before regenerating measurements. Python assertions must be enabled. The second check compares README rows with raw output, checks revision-specific source files, and validates the deployment and live transfer logs.

| Evidence | Reproduction |
|---|---|
| [Real etcd transfer](shard-transfer-live.txt) | Set TEST_DATABASE_URL to a disposable PostgreSQL keyword DSN. With etcd and Python on PATH, run `go test -count=1 -race -v -run '^TestLiveShardTransfer$' .`. |
| [Historical full race run](tests-3493415.txt) | Includes the process suspension test. For verification without process suspension use `GOFLAGS='-skip=^TestZombie$' make evidence` to exclude it. |
| [Machine](machine.txt) and [comparison](REGRESSION-NOTE.md) | Set DATABASE_URL to a disposable keyword DSN. Run `bash scripts/rerun.sh` for the table and `bash scripts/compare-revisions.sh` for historical controls. The machine record is extracted from the first run. |
| [Original storage probe](storage.txt) | The verifier checks the schema and fixture against the recorded revision. Run `bash scripts/measure.sh storage` on a disposable database with several GB free. |
| [Compose smoke](compose-smoke.txt) | Only on a disposable stack, run `bash scripts/compose-smoke.sh`. It removes existing Compose volumes first and brings the new stack down afterward. |
| [Kubernetes smoke](k8s-smoke.txt) | Follow the [existing cluster instructions](../kind.md). The transcript retains the first failed readiness query and successful retry. |
| [Configuration](config.txt) and [API contract](contract.txt) | The extraction commands and source revisions appear in the headers. |
| [SIGSTOP and chaos results](CHAOS-dcbca60622d19882afb7c45d7cabf5290a689308.md) | Includes both raw lab runs and the independent checker transcripts. Only reproduce with permission to inject process faults. |

Each measurement should be reproduced in a separate checkout to preserve the recorded files. Database credentials are excluded. The benchmark checks every submitted ID and result after timing. It tears down its own child processes normally. Timings vary between runs.

## Earlier verification without process suspension

[Race and vet output](tests-2d392c5.txt) is pinned to the measured revision. At that historical revision verify it with `python3 scripts/check-final.py docs/evidence/tests-2d392c5.txt`. This requires a passing result for every current Go test except the explicitly excluded suspension test. The historical full run remains separate. The final evidence commit only updates documentation, logs and verification tooling.

To reproduce on a later commit without adding an untracked file under docs, set TEST_DATABASE_URL and run

```sh
EVIDENCE_DIR=.local/final GOFLAGS='-skip=^TestZombie$' make evidence
python3 scripts/check-final.py ".local/final/tests-$(git rev-parse --short HEAD).txt"
```

## Extended local checks

Use a full Git checkout with assertions enabled. Run `bash scripts/verify-all.sh` (including `python3 scripts/verify-extended.py`) to compare the [race log](tests-54cfa8a.txt), current source, checker counts, time windows, alert checks and additional local fault runs. [Operations](../operations.md) describes the deployment and recovery tests. Retain the raw files in this checkout and regenerate measurements elsewhere.

The [original HTTP baseline](baseline/machine.txt) is archived separately. The [spike](spike.txt) and [fairness](fair.txt) experiments were started from the same pre-optimization commit. To reproduce, use the revision at the start of each log. The [eight-tenant sustained experiment](sustain.txt) ran after both temporary databases stopped. The [four-tenant comparison](sustain-four.txt) used the same Go source, job count, process counts, pool and lease settings. The extra mode was added after the eight-tenant run. No external database is used. These tests require substantial local disk space, PostgreSQL binaries including initdb, Python, etcd, Go and loopback networking. Use a non-root account.

```sh
export PATH="$(pg_config --bindir):$PATH"
python3 -u scripts/scale.py spike
python3 -u scripts/scale.py fair
PREPARE_CLAIMS=on python3 -u scripts/scale.py sustain
PREPARE_CLAIMS=on python3 -u scripts/scale.py sustain-four
```

For the [read-only resource sampler](resources.txt), tee the first two commands into their respective logs and run the sampler command printed in its header while both are live. The samples show cumulative database statistics during part of the experiment. The [full SQL plan](live-plan.txt) was obtained by running `python3 -u scripts/live-plan.py` during fair loading. It runs the actual claim inside a rolled-back transaction on the private fixture. The exact number of pending rows depends on timing.

A common timestamp gates the spike after loading. The fairness and sustained workloads instead open admission by registering workers after loading. Their lag includes time spent preparing the queue. Drain timing ends with a poll observing all effects, so the last polling interval can reduce reported throughput. The checker runs after timing and compares committed effects to distinct payloads and an independently generated ID manifest. Its infinite deadline for these scale tests checks correctness without imposing a recovery SLO. The three chaos seeds have finite deadlines.

The first orchestration shell stopped after the eight-tenant run had shut down and printed PASS because its script was edited in place while running. The scale checks were run again, followed by the four-tenant variant and the private PostgreSQL HTTP reruns. Each measurement has an independent transcript. Avoid editing an active runner.

Prepared statements were unconditional at the two sustained workload revisions. Set PREPARE_CLAIMS=on when reproducing them on the current revision. The final HTTP reruns and [final chaos series](chaos-final.txt) use the unprepared default. The [timed-out HTTP trial](prepared-http/10000-rerun-1.txt) is preserved separately.
