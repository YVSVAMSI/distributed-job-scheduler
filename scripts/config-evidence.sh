#!/usr/bin/env bash
# Record defaults directly from the measured code and deployment files.
set -euo pipefail
echo "Commit: $(git rev-parse HEAD)"
echo 'Command: bash scripts/config-evidence.sh'
git grep -nE '90\)|len\(key\)|bounds :=|oldest_ready|len\(due\)|lease /|rate int|WithTTL|millisecond|100 ms|rand.IntN|interval .5 minutes.|AGING_WINDOW|LEASE_MS|DB_POOL|SLOTS|ADVERTISE|LISTEN|owners \[|j.Max|len\(j.Tenant\)|scheduled_for DESC LIMIT|j.Priority|MaxBytesReader|p.add_argument|ThreadPoolExecutor|interval .30 seconds.|time.sleep|duration_ms|i%8|2h|targets:|port:|replicas:|localhost:|127.0.0.1:|postgres:|scrape_interval|^go ' HEAD -- '*.go' ':!rpc/*' ':!*_test.go' go.mod schema.sql scripts/demo.py compose.yaml deploy/kind.yaml deploy/prometheus.yml
