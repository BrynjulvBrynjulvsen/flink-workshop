#!/usr/bin/env bash
set -euo pipefail
for topic in orders paid-orders revenue-windows region-totals customer-comments enriched-comments feedback-decisions; do
  kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1
done
