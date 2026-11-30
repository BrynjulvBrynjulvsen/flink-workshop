#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  initial|advance|late|recovery) fixture="data/$1.jsonl" ;;
  *) echo 'Usage: ./scripts/send.sh initial|advance|late|recovery' >&2; exit 2 ;;
esac
docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:9092 --topic orders \
  --producer-property acks=all < "$fixture"
printf 'Submitted %s. Inspect Kafka output separately; this is not a Flink processing acknowledgment.\n' "$fixture"
