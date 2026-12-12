#!/usr/bin/env bash
set -euo pipefail
curl -sf http://127.0.0.1:8000/health && echo "FastAPI: UP" || echo "FastAPI: DOWN"
curl -sf http://127.0.0.1:5173 >/dev/null && echo "Frontend: UP" || echo "Frontend: DOWN"
