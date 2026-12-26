#!/usr/bin/env bash
# Historical binaries only accept a role argument. The parent harness still
# checks submitted IDs; post-timing checker flags were added later.
set -euo pipefail
if [[ ${HISTORICAL_BIN:-} ]]; then
  exec "$HISTORICAL_BIN" "$1"
fi
: "${DATABASE_URL:?use an isolated keyword DSN}"
mkdir -p .local
{
  echo "Command: bash scripts/compare-revisions.sh"
  echo "Harness: $(git rev-parse HEAD)"
  echo "Original summary as committed in $(git rev-parse 2c50e6d)"
  git show 2c50e6d:docs/benchmark.txt
  echo "Changes since original output"
  git diff --stat 2c50e6d 76360af -- claim.go dispatch.go store.go schema.sql
  echo "For each historical app: DB_POOL=3 python3 scripts/demo.py --nodes 12 --bench --jobs 10000"
  export DB_POOL=3 BINARY="$PWD/scripts/compare-revisions.sh"
  for ref in 2c50e6d 0c526e2 aa02490 2c50e6d; do
    dir=$(mktemp -d "$PWD/.local/control.XXXXXXXX")
    git archive "$ref" -- '*.go' go.mod go.sum schema.sql | tar -x -C "$dir"
    echo "Application: $(git rev-parse "$ref")"
    (cd "$dir" && go build -o scheduler .)
    HISTORICAL_BIN="$dir/scheduler" python3 scripts/demo.py --nodes 12 --bench --jobs 10000
  done
  echo "Exit status: 0"
} 2>&1 | tee docs/evidence/revision-controls.txt
