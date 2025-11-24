#!/usr/bin/env bash
set -e

echo "=== Test 3: New Node Joining ==="

docker-compose down -v || true

echo "[Test3] Start base services + first 3 Raft nodes"
docker-compose up -d api-gateway appliance-service electronics-service fresh-service food-service logger-service
docker-compose up -d raft-node1 raft-node2 raft-node3

echo "[Test3] Waiting 8s for election among 3 nodes..."
sleep 8

echo "[Test3] Send one operation to cluster via Node1"
python raft_client.py --host localhost --port 6001 --category kitchen --subcategory refrigerator --item 1

echo "[Test3] Now start new node raft-node4"
docker-compose up -d raft-node4

echo "[Test3] Waiting 5s for raft-node4 to sync logs..."
sleep 5

echo "[Test3] Send another operation (Node1, may redirect to leader)"
python raft_client.py --host localhost --port 6001 --category kitchen --subcategory refrigerator --item 1

echo "[Test3] Check logs of Node4 for AppendEntries / ApplyLog:"
docker-compose logs raft-node4 | grep -E "AppendEntries|Apply log" || echo "No AppendEntries/Apply log found in Node4 logs (check manually)."

echo "=== Test 3 Done ==="

