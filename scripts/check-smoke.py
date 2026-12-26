"""Validate the final attempt in an append-only deployment transcript."""
from pathlib import Path
import sys

target = sys.argv[1]
assert target in ("compose", "k8s")
log = Path(f"docs/evidence/{target}-smoke.txt").read_text().rsplit("BEGIN SMOKE", 1)[-1]
for marker in ("PASS cron cancellation", "parent attempts", "Exit status: 0"):
    assert marker in log, marker
if target == "compose":
    for command in ("docker compose down -v","docker compose up --build -d","docker compose ps","docker compose down\n"):
        assert command in log, command
else:
    assert "condition met" in log and "successfully rolled out" in log
print(target, "smoke transcript verified")
