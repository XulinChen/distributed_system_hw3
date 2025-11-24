#!/usr/bin/env bash
set -e

echo "=== Test 2: Kill Leader & Re-Election ==="

# 假设集群已经在跑（如果不确定，可以先跑 Test1）
echo "[Test2] Detect current leader from logs..."

LEADER_LINE=$(docker-compose logs raft-node1 raft-node2 raft-node3 raft-node4 raft-node5 | grep "wins election" | tail -n 1 || true)
echo "[Test2] Last 'wins election' line: $LEADER_LINE"

LEADER_ID=$(echo "$LEADER_LINE" | sed -E 's/.*Node ([0-9]+).*/\1/')

if [ -z "$LEADER_ID" ]; then
  echo "[Test2] Could not detect leader_id from logs, default to Node 1"
  LEADER_ID=1
fi

echo "[Test2] Current leader is Node ${LEADER_ID}"

LEADER_SERVICE="raft-node${LEADER_ID}"
echo "[Test2] Stopping leader container: ${LEADER_SERVICE}"
docker-compose stop "${LEADER_SERVICE}"

echo "[Test2] Waiting 8s for re-election..."
sleep 8

echo "[Test2] Use client again (connect to Node1, may redirect)..."
python raft_client.py --host localhost --port 6001 --category kitchen --subcategory refrigerator --item 1

echo "[Test2] Check logs for new election result:"
docker-compose logs raft-node1 raft-node2 raft-node3 raft-node4 raft-node5 | grep "wins election" || echo "[Test2] No 'wins election' lines found (maybe printed earlier)."

echo "=== Test 2 Done ==="

