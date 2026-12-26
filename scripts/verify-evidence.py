"""Cross-check retained lab outputs and the headline README table."""
from pathlib import Path
import re
import subprocess

folder = Path("docs/evidence")
readme = Path("README.md").read_text()
for mode in ("storage", "3000", "10000"):
    file = folder / (mode + ".txt")
    log = file.read_text()
    assert str(file) in readme
    for field in ("CPU", "RAM", "OS", "PostgreSQL", "Processes", "DB_POOL", "Command"):
        assert re.search("^" + field + ": .+", log, re.M), field
    rev = re.search(r"Commit: ([a-f0-9]{40})", log)[1]
    subprocess.run(["git","rev-parse","--verify",rev+"^{commit}"], check=True)
    subprocess.run(["git","diff","--exit-code",rev,"--","*.go","go.mod","go.sum",
                    "schema.sql","scripts/demo.py","scripts/storage.sql"],check=True)
    assert "Command: bash scripts/measure.sh " + mode + "\n" in log
    assert log.endswith("Exit status: 0\n")
    if mode == "storage":
        assert "10000001" in log and "ROLLBACK" in log and "Index Scan" in log
        delay = re.search(r"Execution Time: ([0-9.]+) ms",log)[1]
        size = re.search(r"10000001\|([0-9]+ MB)",log)[1]
        assert delay+" ms" in readme and size in readme and "10,000,001" in readme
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
