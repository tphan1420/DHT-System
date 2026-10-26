#!/usr/bin/env bash
# Smoke test: the bootstrap peer accepts connections on its published HTTP port.
# Usage: bash scripts/smoke-test.sh   (start the peer network first with `make up`)
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
HOST=127.0.0.1
PORT="${KADSHARE_HTTP_HOST_PORT:-8080}"

for i in $(seq 1 30); do
  if (exec 3<>"/dev/tcp/$HOST/$PORT") 2>/dev/null; then
    echo "OK: bootstrap node HTTP port is reachable on $HOST:$PORT"
    exit 0
  fi
  sleep 1
done

echo "FAIL: nothing accepts connections on $HOST:$PORT after 30s"
docker compose ps
docker compose logs --tail=50 bootstrap
exit 1
