#!/usr/bin/env bash
# 不依赖 Docker 的本机双实例启动方式（需要 fastapi/uvicorn/httpx，见 README）。
set -euo pipefail
cd "$(dirname "$0")/.."

export PYTHONPATH="${PYTHONPATH:-}:$(pwd)"
mkdir -p data

SERVER_ID=A \
PEER_API=http://127.0.0.1:9102 \
PEER_DOCS_URL=http://127.0.0.1:9102/docs \
SERVER_IP=10.0.0.1 \
UDP_PORT=6767 \
DB_PATH=data/dhcp-a.db \
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 9101 &
PID_A=$!

SERVER_ID=B \
PEER_API=http://127.0.0.1:9101 \
PEER_DOCS_URL=http://127.0.0.1:9101/docs \
SERVER_IP=10.0.0.2 \
UDP_PORT=6768 \
DB_PATH=data/dhcp-b.db \
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 9102 &
PID_B=$!

echo "server A pid=$PID_A (HTTP 9101 / UDP 6767), server B pid=$PID_B (HTTP 9102 / UDP 6768)"
trap 'kill $PID_A $PID_B 2>/dev/null || true' INT TERM
wait
