#!/usr/bin/env bash
# This test resets the scheduler Compose volumes. Run only on a disposable stack.
set -eu
exec >>docs/evidence/compose-smoke.txt 2>&1
echo "BEGIN SMOKE $(git rev-parse HEAD)"
export COMPOSE_PROGRESS=plain
cleanup() {
  rc=$?
  trap - EXIT
  docker compose ps || rc=1
  docker compose down || rc=1
  echo "Exit status: $rc"
  exit "$rc"
}
set -x
docker compose down -v
trap cleanup EXIT
docker compose up --build -d
curl -fsS --retry 15 --retry-connrefused --retry-delay 2 http://localhost:8080/metrics
python3 scripts/smoke.py
