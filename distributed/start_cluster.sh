#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
make
mkdir -p data/node1 data/node2 data/node3 logs
PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM
./build/kvserver --port 7071 --workers 4 --data data/node1/data.db --log logs/node1.log & PIDS+=("$!")
./build/kvserver --port 7072 --workers 4 --data data/node2/data.db --log logs/node2.log & PIDS+=("$!")
./build/kvserver --port 7073 --workers 4 --data data/node3/data.db --log logs/node3.log & PIDS+=("$!")
export KV_NODES="127.0.0.1:7071,127.0.0.1:7072,127.0.0.1:7073"
export KV_GATEWAY_HOST="127.0.0.1" KV_GATEWAY_PORT="7070" KV_REPLICAS="2"
python3 distributed/gateway.py & PIDS+=("$!")
echo "Gateway: 127.0.0.1:7070 | storage nodes: 7071, 7072, 7073"
wait
