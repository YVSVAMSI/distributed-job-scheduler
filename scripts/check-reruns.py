"""Validate experiment metadata, measured source and raw benchmark outcomes."""
from pathlib import Path
import re
import subprocess

root = Path("docs/evidence")
machine = (root/"machine.txt").read_text()
revision = re.search(r"Commit: ([0-9a-f]{40})",machine)[1]
for key in ("CPU:", "RAM:", "OS:", "PostgreSQL:", "etcd Version:", "go version"):
    assert key in machine, key
subprocess.run(["git","diff","--exit-code",revision,"--","*.go","schema.sql","go.mod","go.sum",
                "scripts/demo.py","scripts/etcd-member.py"],check=True)
for count, nodes, pool in [(3000,10,4),(10000,12,3)]:
    for iteration in (1,2):
        file = root / f"{count}-rerun-{iteration}.txt"
        log = file.read_text()
        for field in [f"Commit: {revision}",f"DB_POOL: {pool}\n",f"--nodes {nodes} --bench --jobs {count}",
                      f"expected={count} runs={count} invalid=0 missing_jobs=0 manifest_missing=0",
                      "p99_ms=", "throughput=", "Exit status: 0"]:
            assert field in log, (file,field)
        print(file,"verified")
