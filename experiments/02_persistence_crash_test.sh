#!/usr/bin/env bash
# Experiment 02: Persistence Crash Test (RDB vs AOF under hard `docker kill`)
#
# Simulates sudden power loss (`docker kill`, SIGKILL — no graceful shutdown!)
# to observe data loss with default RDB snapshots vs durability with AOF.

set -euo pipefail

TMP_DIR="$(mktemp -d)"
RDB_DIR="$TMP_DIR/rdb"
AOF_DIR="$TMP_DIR/aof"
mkdir -p "$RDB_DIR" "$AOF_DIR"

cleanup() {
  docker rm -f redis-crash-rdb redis-crash-aof >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "=== Starting two ephemeral Redis containers (RDB-only vs AOF-always) ==="
docker run -d --name redis-crash-rdb -v "$RDB_DIR:/data" redis:7-alpine \
  redis-server --save 900 1 --appendonly no >/dev/null

docker run -d --name redis-crash-aof -v "$AOF_DIR:/data" redis:7-alpine \
  redis-server --save "" --appendonly yes --appendfsync always >/dev/null

sleep 1.5

echo "=== Writing 'order:important' to BOTH containers ==="
docker exec redis-crash-rdb redis-cli SET order:important "paid-100-usd" >/dev/null
docker exec redis-crash-aof redis-cli SET order:important "paid-100-usd" >/dev/null

echo "=== Simulating sudden power loss with 'docker kill' (SIGKILL) ==="
docker kill redis-crash-rdb redis-crash-aof >/dev/null

echo "=== Restarting both containers from their /data volumes ==="
docker start redis-crash-rdb redis-crash-aof >/dev/null
sleep 1.5

RDB_VAL="$(docker exec redis-crash-rdb redis-cli GET order:important)"
AOF_VAL="$(docker exec redis-crash-aof redis-cli GET order:important)"

echo ""
echo "Result after hard crash:"
echo "  RDB-only (save 900 1)  -> order:important = '${RDB_VAL:-<MISSING - DATA LOST>}'"
echo "  AOF (fsync always)     -> order:important = '${AOF_VAL:-<MISSING - DATA LOST>}'"
echo ""
echo "Interview talking points:"
echo "  - RDB: Compact point-in-time snapshots (great for backups & fast restarts), but you lose everything since last snapshot."
echo "  - AOF: Logs every write command. 'appendfsync everysec' is the production sweet spot (<=1s data loss, high throughput)."
echo "  - Production best practice: Enable BOTH (RDB + AOF hybrid preamble) for durability + fast restarts."
