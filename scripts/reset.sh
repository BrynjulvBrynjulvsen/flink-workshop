#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" != --delete-workshop-data ]]; then
  echo 'This deletes this Compose project’s Kafka data and checkpoints.'
  echo 'Use ./scripts/reset.sh --delete-workshop-data to confirm.'
  exit 2
fi
docker compose down --volumes --remove-orphans
./scripts/up.sh
