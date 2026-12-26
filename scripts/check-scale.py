"""Fail closed on incomplete scale runs, including partial drains."""
from pathlib import Path
import re
import sys

for mode in sys.argv[1:] or ("spike","fair","sustain"):
    log = Path(f"docs/evidence/{mode}.txt").read_text()
    assert re.search(r"revision=[a-f0-9]{40}",log)
    assert log.endswith("PASS "+mode+"\n")
    if mode=="sustain-four":
        assert "tenants=4" in log
    if mode == "fair":
        assert "hot_pending=5000000" in log and "small_effects=1" in log
        assert float(re.search(r"small_start_ms=([\d.]+)",log)[1]) < 30000
    else:
        n = 1000000 if mode == "spike" else 200000
        assert f"due={n} distinct_times=1" in log
        assert f"expected={n} runs={n} invalid=0 missing_jobs=0 manifest_missing=0" in log
        assert f"effects={n}" in log
        assert float(re.search("drain_seconds=([0-9.]+)",log)[1]) >= 60
    print(mode, "verified")
