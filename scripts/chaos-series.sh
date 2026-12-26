#!/usr/bin/env bash
# Requires explicit authorization to suspend and terminate local child processes.
set -euo pipefail
: "${TOXIPROXY:?supply local toxiproxy-server binary}"
: "${DATABASE_URL:?use scripts/private-db.sh}"
export BINARY="$PWD/.local/series" DB_POOL=4
go build -o "$BINARY" .
echo "Source $(git rev-parse HEAD)"
echo "Command: TOXIPROXY=.local/bin/server bash scripts/private-db.sh bash scripts/chaos-series.sh"
go version
psql "$DATABASE_URL" -XAtc "select version()"
etcd --version
for seed in 11 23 97; do
  echo "python3 scripts/demo.py --seed $seed --toxiproxy $TOXIPROXY"
  python3 scripts/demo.py --seed "$seed" --toxiproxy "$TOXIPROXY"
done
echo "PASS chaos series"
