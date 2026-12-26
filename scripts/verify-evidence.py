"""Cross-check retained lab outputs and the headline README table."""
from pathlib import Path
import re
import subprocess
import sys

folder = Path("docs/evidence")
current = Path("README.md").read_text()
# Preserve the earlier verification against the README that actually reported
# the old measurements, including all source and workload inputs at that time.
archive = "4a86494"
readme = subprocess.check_output(["git","show",archive+":README.md"],text=True)
for mode in ("storage", "3000", "10000"):
    file = folder / (mode + ".txt")
    log = file.read_text()
    assert str(file) in readme
    for field in ("CPU", "RAM", "OS", "PostgreSQL", "Processes", "DB_POOL", "Command"):
        assert re.search("^" + field + ": .+", log, re.M), field
    rev = re.search(r"Commit: ([a-f0-9]{40})", log)[1]
    subprocess.run(["git","rev-parse","--verify",rev+"^{commit}"], check=True)
    subprocess.run(["git","diff","--exit-code",rev,archive,"--","*.go","go.mod","go.sum",
                    "schema.sql","scripts/demo.py","scripts/storage.sql"],check=True)
    assert "Command: bash scripts/measure.sh " + mode + "\n" in log
    assert log.endswith("Exit status: 0\n")
    if mode == "storage":
        subprocess.run(["git","diff","--exit-code",rev,"--","schema.sql","scripts/storage.sql"],check=True)
        assert "10000001" in log and "ROLLBACK" in log and "Index Scan" in log
        delay = re.search(r"Execution Time: ([0-9.]+) ms",log)[1]
        size = re.search(r"10000001\|([0-9]+ MB)",log)[1]
        assert delay+" ms" in readme and size in readme and "10,000,001" in readme
        assert delay+" ms" in current and size in current and str(file) in current
    else:
        assert f"expected={mode} runs={mode} invalid=0 missing_jobs=0 manifest_missing=0" in log
        rate = re.search(r"throughput=([0-9.]+)/s", log)[1]
        lag = re.search(r"p99_ms=([0-9.]+)", log)[1]
        elapsed = re.search(r"elapsed=([0-9.]+)s",log)[1]
        sched, workers = re.search(r"Processes: (\d+) schedulers, (\d+) workers",log).groups()
        row = f"| {int(mode):,} | {sched} + {workers} | {elapsed} s | {rate} jobs/s | {lag} ms |"
        assert row in readme, row
        assert "expired=0" in log
        assert "--jobs " + mode in log
print("Verified benchmark and storage evidence")

subprocess.run([sys.executable,"scripts/check-reruns.py"],check=True)
for size in (3000,10000):
    for index in (1,2):
        path = folder / f"{size}-rerun-{index}.txt"
        log = path.read_text()
        assert f"Command: bash scripts/measure.sh {size} {index}\n" in log
        for field in ("CPU:", "RAM:", "OS:", "PostgreSQL:", "etcd Version:", "go version"):
            line = next(line for line in log.splitlines() if line.startswith(field))
            assert line in (folder/"machine.txt").read_text()
        sched,workers = re.search(r"Processes: (\d+) schedulers, (\d+) workers",log).groups()
        elapsed,rate = re.search(r"elapsed=([0-9.]+)s throughput=([0-9.]+)/s",log).groups()
        lag = re.search(r"p99_ms=([0-9.]+)",log)[1]
        row = f"| {size:,} | {sched} + {workers} | {elapsed} s | {rate} jobs/s | {lag} ms | [Run {index}]({path}) |"
        assert row in current.splitlines(),row
        assert "expired=0" in log and log.endswith("Exit status: 0\n")
assert len([line for line in current.splitlines() if "jobs/s |" in line]) == 4
for target in ("compose","k8s"):
    subprocess.run([sys.executable,"scripts/check-smoke.py",target],check=True)
live = (folder/"shard-transfer-live.txt").read_text()
for marker in ("--- PASS: TestLiveShardTransfer", "stale_shard_epoch", "A cached claim returned no rows",
               "effects=1", "maximum_unowned_upper_bound=", "membership_TTL="):
    assert marker in live, marker
print("Verified live transfer, deployment transcripts and all rerun rows")
