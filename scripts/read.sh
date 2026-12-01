#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  orders|paid-orders|revenue-windows|region-totals|customer-comments|enriched-comments|feedback-decisions|feedback-predictions) topic="$1" ;;
  *) echo 'Usage: ./scripts/read.sh orders|paid-orders|revenue-windows|region-totals|customer-comments|enriched-comments|feedback-decisions|feedback-predictions' >&2; exit 2 ;;
esac
exec docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 --topic "$topic" --from-beginning \
  --property print.key=true --property key.separator=' => '
