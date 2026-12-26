#!/usr/bin/env bash
# Avoid overlapping the dedicated throughput measurement with the large fixtures.
set -euo pipefail
deadline=$((SECONDS+7200))
for mode in spike fair; do
  log="docs/evidence/$mode.txt"
  test -s "$log"
  until grep -q "^PASS $mode$" "$log"; do
    if grep -q '^Traceback' "$log" || (( SECONDS>=deadline )); then
      echo "Check $log before continuing" >&2
      exit 1
    fi
    sleep 5
  done
done
for mode in sustain sustain-four; do
  PREPARE_CLAIMS=on python3 -u scripts/scale.py "$mode" 2>&1 | tee "docs/evidence/$mode.txt"
  python3 scripts/check-scale.py "$mode"
done
python3 scripts/check-scale.py
PREPARE_CLAIMS=off bash scripts/private-db.sh bash scripts/rerun.sh
