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

[Race and vet output](tests-2d392c5.txt) is pinned to the measured revision. Verify it with `python3 scripts/check-final.py docs/evidence/tests-2d392c5.txt`. This requires a passing result for every current Go test except the explicitly excluded suspension test. The historical full run remains separate. The final evidence commit only updates documentation, logs and verification tooling.

To reproduce on a later commit without adding an untracked file under docs, set TEST_DATABASE_URL and run

```sh
EVIDENCE_DIR=.local/final GOFLAGS='-skip=^TestZombie$' make evidence
python3 scripts/check-final.py ".local/final/tests-$(git rev-parse --short HEAD).txt"
```
