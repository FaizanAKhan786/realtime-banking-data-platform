#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

docker compose --profile full up -d --build
sleep 10
python -c "from connectors.debezium.register_connector import register_debezium_connector; print(register_debezium_connector())"
