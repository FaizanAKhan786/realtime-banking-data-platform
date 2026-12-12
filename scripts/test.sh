#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ruff check .
pytest -m "not performance" --cov --cov-report=term-missing
(cd frontend && npm test && npm run build)
