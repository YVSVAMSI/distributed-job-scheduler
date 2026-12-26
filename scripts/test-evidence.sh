#!/usr/bin/env bash
set -euo pipefail
: "${TEST_DATABASE_URL:?Provide a disposable PostgreSQL keyword DSN}"
dir=${EVIDENCE_DIR:-docs/evidence}
mkdir -p "$dir"
file="$dir/tests-$(git rev-parse --short HEAD).txt"
{
  echo "Commit: $(git rev-parse HEAD)"
  go version
  if [[ ${GOFLAGS:-} == '-skip=^TestZombie$' ]]; then
    echo 'GOFLAGS=-skip=^TestZombie$'
  elif [[ -n ${GOFLAGS:-} ]]; then
    echo 'Non-default GOFLAGS supplied'
  fi
  echo 'Command: go vet ./...'
  go vet ./...
  echo 'Command: go test -count=1 -race -v ./...'
  go test -count=1 -race -v ./...
} 2>&1 | tee "$file"
