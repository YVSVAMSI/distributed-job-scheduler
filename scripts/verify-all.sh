#!/usr/bin/env bash
set -euo pipefail
echo "bash scripts/verify-all.sh $(git rev-parse HEAD)"
python3 scripts/verify-docs.py
python3 scripts/verify-evidence.py
python3 scripts/verify-extended.py
