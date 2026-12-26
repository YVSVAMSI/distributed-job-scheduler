#!/usr/bin/env bash
set -euo pipefail
echo "Commit: $(git rev-parse HEAD)"
echo 'Command: bash scripts/contract-evidence.sh'
git grep -nE 'WriteHeader|409|codes\[201\]|codes\[200\]|Idempotency-Key|StatusCode|fail_first|job.id|TraceID\(' HEAD -- api.go idempotency_test.go trace_test.go scripts/smoke.py
