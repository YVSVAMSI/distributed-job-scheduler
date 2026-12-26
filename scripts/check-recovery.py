from pathlib import Path
import sys
log = Path(sys.argv[1]).read_text()
for expected in ("interrupted cron transaction rolled back", "quorum unavailable",
                 "leadership restored", "standby caught up", "promoted",
                 "expected=2 runs=2 invalid=0 missing_jobs=0 manifest_missing=0",
                 "restored backup", "PASS recovery"):
    assert expected in log, expected
assert log.count("expected=2 runs=2 invalid=0 missing_jobs=0 manifest_missing=0")==2
print("Verified recovery and backup checks")
