#!/usr/bin/env bash
set -euo pipefail
dir=docs/evidence
mkdir -p "$dir"
for size in 3000 10000; do
  for run in 1 2; do
    bash scripts/measure.sh "$size" "$run"
    if [[ "$size-$run" == 3000-1 ]]; then
      sed '/^Processes:/d; /^DB_POOL:/d; /^Workload:/,$d' "$dir/3000-rerun-1.txt" > "$dir/machine.txt"
    fi
  done
done
python3 scripts/check-reruns.py
