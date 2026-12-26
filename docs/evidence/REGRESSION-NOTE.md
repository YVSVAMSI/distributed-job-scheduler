# Historical throughput and first-start delay

This comparison describes the archived pre-preparation baseline. For the subsequent HTTP timeout and default plan selection see the [trial analysis](../bugs.md). The current measurements are in the [README](../../README.md).

All observations below cover 10,000 submissions. The interval starts before HTTP submission and ends at the first poll observing all completions. p99 is scheduled time to first start, measured by PostgreSQL.

| Revision | Jobs/s | p99 ms | Evidence |
|---|---:|---:|---|
| 2c50e6d | 1117.2 | 183.73 | [Original summary preserved in the comparison](revision-controls.txt) |
| 76360af | 919.7 | 608.87 | [Previous measured source](10000.txt) |
| 50de867 | 1126.1 | 188.20 | [Rerun A](baseline/10000-rerun-1.txt) |
| 50de867 | 1045.1 | 181.10 | [Rerun B](baseline/10000-rerun-2.txt) |

The first hash identifies the commit that introduced the historical output. Its summary lacks the actual build SHA and machine details. The remaining hashes are the revisions recorded by the measurement wrapper. The [machine record](baseline/machine.txt) and reruns identify the current toolchain. The production Go and SQL sources are identical between the previous measured source and these reruns.

## Controlled comparison

To check whether the historical difference persists, [the comparison script](../../scripts/compare-revisions.sh) builds archived source in isolated directories, then runs the same current benchmark driver against each binary. The driver uses 12 schedulers, 12 workers and a pool of 3 per service. The old CLI accepts just the role, so the launcher omits newer checker flags. The driver verifies the exact ID set and payload results. The checker runs after timing. No chaos mode is used.

[Raw control output](revision-controls.txt) in execution order

| Build | Jobs/s | p99 ms |
|---|---:|---:|
| 2c50e6d before | 1265.8 | 108.05 |
| 0c526e2 with epochs | 1148.4 | 144.12 |
| aa02490 with aging | 1111.6 | 198.69 |
| 2c50e6d after | 1001.4 | 151.22 |

## Where extra work entered

Inspect with `git diff 2c50e6d 76360af -- claim.go dispatch.go store.go schema.sql` and `git diff 76360af 50de867 -- claim.go dispatch.go store.go schema.sql`.

- The epoch change joins shard and epoch pairs and holds a shared row lock during the claim. Start and renewal check the epoch. Completion joins and locks the epoch record alongside the existing run lock.
- The aging change probes the oldest eligible row before the priority lookup. The [plan](tests-3493415.txt) shows both index probes for fresh jobs. PostgreSQL also maintains the new pending index and the submission-key index.
- Dispatch still uses jitter and a unary RPC. It now passes epoch grants into the claim. Rejection logging on failures cannot explain the extra cost on every successful job. No per-query wait profile was collected.

**Conclusion.** The previous slowdown was observed, but a repeatable throughput regression is unproven. Both current throughput observations fall inside the range of the two original-build controls. Both current p99 observations are above those controls, consistent with some additional scheduling cost. The earlier 608.87 ms delay did not repeat with unchanged production code. The old summary cannot establish identical setup, and run order, caching and background load were uncontrolled. These data cannot assign the difference to a particular change or to setup alone. No optimization or regression fix is claimed.

To reproduce, use the disposable database instructions in [the evidence index](README.md) and run `bash scripts/rerun.sh`, then `bash scripts/compare-revisions.sh` in a full checkout.
