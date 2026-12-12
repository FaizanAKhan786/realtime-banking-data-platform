#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

uvicorn api.main:app --host 127.0.0.1 --port 8000 &
echo $! > .api.pid
(cd frontend && npm run dev -- --port 5173 --host 127.0.0.1) &
echo $! > .ui.pid
echo "Lightweight Mode started: API=http://127.0.0.1:8000 UI=http://127.0.0.1:5173"
