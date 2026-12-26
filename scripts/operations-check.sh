#!/usr/bin/env bash
set -euo pipefail
echo "bash scripts/operations-check.sh $(git rev-parse HEAD)"
docker run --rm --network none --entrypoint /bin/promtool -v "$PWD/deploy:/etc/prometheus:ro" -w /etc/prometheus prom/prometheus:v3.5.0 check config prometheus.yml
docker run --rm --network none --entrypoint /bin/promtool -v "$PWD/deploy:/etc/prometheus:ro" -w /etc/prometheus prom/prometheus:v3.5.0 test rules alerts-test.yml
