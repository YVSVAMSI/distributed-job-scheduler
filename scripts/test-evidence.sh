#!/usr/bin/env bash
set -euo pipefail
: "${TEST_DATABASE_URL:?Provide a disposable PostgreSQL keyword DSN}"
mkdir -p docs/evidence
file="docs/evidence/tests-$(git rev-parse --short HEAD).txt"
{
  echo "Commit: $(git rev-parse HEAD)"
  go version
  echo 'Command: go vet ./...'
  go vet ./...
  echo 'Command: go test -count=1 -race -v ./...'
  go test -count=1 -race -v ./...
} 2>&1 | tee "$file"
