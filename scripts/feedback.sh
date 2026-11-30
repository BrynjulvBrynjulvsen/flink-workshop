#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" == sql ]]; then
  exec docker compose run --rm --no-deps sql-client -i /workspace/sql/04-feedback-tables.sql
fi
exec docker compose exec -T demo-api python feedbackctl.py "$@"
