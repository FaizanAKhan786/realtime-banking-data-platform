#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
[ -f .env ] || cp .env.example .env

python -m generators.cli --profile development --seed 42 --seed-db
python -c "from pathlib import Path; from storage.local_analytics import LocalAnalyticalStore; from analytics.warehouse_scd import StarSchemaWarehouse; from quality.framework import DataQualityEngine; LocalAnalyticalStore().load_from_dataset_dir(Path('data/samples')); wh = StarSchemaWarehouse(); wh.apply_scd1_branches_and_merchants(); wh.apply_scd2_customers(); wh.load_fact_transactions_incremental(); print('DQ Score:', DataQualityEngine().run_all_rules()['overall_score_pct'])"
