#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose ps
docker compose exec -T jobmanager wget -qO- http://localhost:8081/overview
printf '\nThe overview must report at least one TaskManager and four total slots.\n'
docker compose exec -T jobmanager /opt/flink/bin/flink list
