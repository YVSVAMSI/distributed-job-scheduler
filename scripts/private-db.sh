#!/usr/bin/env bash
# Execute an evidence command on a fresh socket-only PostgreSQL instance.
set -euo pipefail
export PATH="$(pg_config --bindir):$PATH"
lab=$(mktemp -d /tmp/scheduler-tests.XXXXXXXX)
initdb -D "$lab/db" -A trust -E UTF8 >/dev/null
pg_ctl -D "$lab/db" -o "-k $lab -h ''" -l "$lab/postgres.log" start
cleanup(){
  pg_ctl -D "$lab/db" -m fast stop && python3 -c 'import shutil,sys; shutil.rmtree(sys.argv[1])' "$lab"
}
trap cleanup EXIT
export DATABASE_URL="host=$lab dbname=postgres sslmode=disable"
export TEST_DATABASE_URL="$DATABASE_URL"
"$@"
