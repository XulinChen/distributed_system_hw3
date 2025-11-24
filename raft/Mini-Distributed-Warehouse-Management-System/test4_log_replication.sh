#!/usr/bin/env bash
set -e

echo "=== Test 4: Log Replication ==="

# 假设集群已在运行（如 Test1 后）

echo "[Test4] Send 5 operations via Node1 (client will redirect to leader if needed)"
python raft_client.py --host localhost --port 6001 --category kitchen --subcategory refrigerator --item 1 --count 5

echo "[Test4] Waiting 5s for replication & commit..."
sleep 5

echo "[Test4] Check ApplyLog outputs from all nodes:"
docker-compose logs raft-node1 raft-node2 raft-node3 raft-node4 raft-node5 | grep "Apply log" || echo "No 'Apply log' lines found, maybe your logs are filtered."

echo "=== Test 4 Done ==="

