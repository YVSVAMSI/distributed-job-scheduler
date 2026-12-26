import sys
from pathlib import Path
log=Path(sys.argv[1]).read_text()
for value in ("submit -> dispatch -> execute and commit", "scheduler_queue_depth", "scheduler_lag_p99_seconds", "scheduler_lease_expirations_total", "PASS telemetry"):
    assert value in log,value
print("Telemetry evidence verified")
