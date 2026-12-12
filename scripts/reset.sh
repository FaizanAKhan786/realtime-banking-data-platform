#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ "${1:-}" != "--yes" ]; then
  read -r -p "WARNING: Delete local delta/checkpoints/quarantine/local_db data? Type YES: " ans
  [ "$ans" = "YES" ] || { echo "Cancelled."; exit 0; }
fi

./scripts/stop.sh
rm -rf data/delta data/checkpoints data/quarantine data/local_db data/generated
echo "Reset complete."
