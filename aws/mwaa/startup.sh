#!/bin/sh
# Amazon MWAA startup script: exports synthetic/SSM environment configuration before Airflow worker start
set -euo pipefail

export EXECUTION_MODE="${EXECUTION_MODE:-aws}"
export DBT_TARGET="${DBT_TARGET:-redshift}"
export PYTHONPATH="/usr/local/airflow/dags:${PYTHONPATH:-}"
echo "MWAA startup configured for EXECUTION_MODE=${EXECUTION_MODE} DBT_TARGET=${DBT_TARGET}"
