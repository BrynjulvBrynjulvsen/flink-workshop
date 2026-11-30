#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -eq 0 ]]; then
  exec docker compose run --rm --no-deps sql-client -i /workspace/sql/00-tables.sql
fi
if [[ $# -ne 1 || "$1" != sql/*.sql || "$1" == *..* || ! -f "$1" ]]; then
  echo 'Usage: ./scripts/sql.sh [sql/solutions/01-filter.sql]' >&2
  exit 2
fi
# Explicit remote target: SQL planning happens here, tasks run in the cluster.
# -f exits after detached INSERT submission; inspect the job in the Flink UI.
setup=/workspace/sql/00-tables.sql
if [[ "$1" == sql/*/04-feedback.sql ]]; then setup=/workspace/sql/04-feedback-tables.sql; fi
exec docker compose run --rm --no-deps -T sql-client -i "$setup" -f "/workspace/$1"
