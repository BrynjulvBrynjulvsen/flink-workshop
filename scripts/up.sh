#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --build --wait --wait-timeout 180 kafka jobmanager taskmanager slides
./scripts/status.sh
