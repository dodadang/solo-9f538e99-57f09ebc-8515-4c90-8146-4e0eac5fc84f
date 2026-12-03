#!/usr/bin/env bash
# 启动 Flask 演练页（本地裸实例模式，连接 127.0.0.1:5544/5545）。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PRIMARY_DSN="host=127.0.0.1 port=5544 dbname=registry user=drill"
export SUB_DSN="host=127.0.0.1 port=5545 dbname=registry user=drill"
export FLASK_PORT="${FLASK_PORT:-8000}"
VENV_PY="${VENV_PY:-$HOME/venv/bin/python}"
cd "$ROOT"
exec "$VENV_PY" -m app.main
