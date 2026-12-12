#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

python -m generators.cli --transactions 10000 --seed 42 --seed-db
python -m generators.stream --rate 1000 --duration 2 --mode local
python -m spark_jobs.streaming.pipeline --source file
./scripts/start-lite.sh
