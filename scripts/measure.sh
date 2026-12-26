#!/usr/bin/env bash
# Run from repository root with a disposable database and keyword DATABASE_URL.
set -euo pipefail
: "${DATABASE_URL:?Provide a disposable PostgreSQL keyword DSN}"
run=${2:-}
mode=${1:?choose 3000, 10000, storage or chaos}
case "$mode" in
  3000) nodes=10; pool=4 ;;
  10000) nodes=12; pool=3 ;;
  storage) nodes=0; pool=none ;;
  chaos) nodes=3; pool=4; : "${TOXIPROXY:?provide the toxiproxy-server binary}" ;;
  *) exit 2 ;;
esac
if [[ -n "$run" ]]; then
  [[ "$mode" =~ ^(3000|10000)$ && "$run" =~ ^[12]$ ]] || exit 2
fi
git diff --quiet HEAD -- '*.go' go.mod go.sum schema.sql scripts/demo.py scripts/etcd-member.py scripts/storage.sql || {
  echo "Commit the measured source first" >&2; exit 1; }
mkdir -p docs/evidence .local
if [[ "$mode" == storage ]]; then
  processes="1 psql client, 0 scheduler, 0 worker, 0 API, 0 etcd"
  cmd=(psql -X -A -v ON_ERROR_STOP=1 -f scripts/storage.sql)
else
  processes="$nodes schedulers, $nodes workers, 1 API, 1 etcd, 1 Python client"
  go build -o .local/measured .
  export BINARY=.local/measured DB_POOL="$pool"
  cmd=(python3 scripts/demo.py --nodes "$nodes")
  if [[ "$mode" == chaos ]]; then
    processes+=", 1 Toxiproxy"
    cmd+=(--jobs 120 --seed 7 --toxiproxy "$TOXIPROXY")
  else
    cmd+=(--bench --jobs "$mode")
  fi
fi
{
  echo "Commit: $(git rev-parse HEAD)"
  echo "Command: bash scripts/measure.sh $mode${run:+ $run}"
  echo "UTC: $(date -u +%FT%TZ)"
  echo "OS: $(uname -srm)"
  if [[ $(uname -s) == Darwin ]]; then
    sw_vers
    echo "CPU: $(sysctl -n machdep.cpu.brand_string) ($(sysctl -n hw.logicalcpu) logical CPUs)"
    echo "RAM: $(sysctl -n hw.memsize) bytes"
  else
    echo "CPU: $(lscpu | grep 'Model name') ($(nproc) logical CPUs)"
    echo "RAM: $(grep MemTotal /proc/meminfo)"
  fi
  echo "PostgreSQL: $(psql "$DATABASE_URL" -XAtc 'SELECT version()')"
  echo "Processes: $processes"
  echo "DB_POOL: $pool"
  go version
  if [[ "$mode" != storage ]]; then etcd --version; fi
  printf 'Workload: '
  printf '%q ' "${cmd[@]}"
  echo '(DATABASE_URL supplied separately)'
  if [[ "$mode" == storage ]]; then
    "${cmd[@]}" "$DATABASE_URL"
  else
    "${cmd[@]}"
  fi
  echo "Exit status: 0"
} 2>&1 | tee "docs/evidence/$mode${run:+-rerun-$run}.txt"
