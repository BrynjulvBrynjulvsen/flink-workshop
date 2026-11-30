#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -ne 1 || ! "$1" =~ ^[0-9a-f]{32}$ ]]; then
  echo 'Usage: ./scripts/cancel.sh <32-character job ID from Flink UI>' >&2; exit 2
fi
exec docker compose exec -T jobmanager /opt/flink/bin/flink cancel "$1"
