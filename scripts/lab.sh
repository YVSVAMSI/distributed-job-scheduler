#!/usr/bin/env bash
# Use a private Unix socket and a local-only database for native tests and demos.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .local
if ! command -v go >/dev/null && [[ -x ../raftkv/work/.toolchain/bin/go ]]; then
  export PATH="$PWD/../raftkv/work/.toolchain/bin:$PATH"
  export GOPATH="$PWD/.local" GOCACHE="$PWD/.local/cache"
fi
if ! command -v etcd >/dev/null; then
  for tool in ../raftkv/work/etcd/*/etcd; do
    if [[ -x "$tool" ]]; then export PATH="$PWD/$(dirname "$tool"):$PATH"; break; fi
  done
fi
export PATH="$(pg_config --bindir):$PATH"
lab=$(mktemp -d /tmp/scheduler.XXXXXXXX)
initdb -D "$lab/db" -A trust -E UTF8 >/dev/null
pg_ctl -D "$lab/db" -o "-k $lab -h ''" -l "$lab/postgres.log" start
trap 'pg_ctl -D "$lab/db" -m fast stop; echo "Database retained at $lab/db"' EXIT
export DATABASE_URL="host=$lab dbname=postgres sslmode=disable"
export TEST_DATABASE_URL="$DATABASE_URL"
make test build
python3 scripts/demo.py "$@"
