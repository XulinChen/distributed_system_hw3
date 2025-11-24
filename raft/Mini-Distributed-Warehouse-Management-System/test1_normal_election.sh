#!/usr/bin/env bash
set -e

echo "=== Test 1: Normal Election ==="

# 1. 清理旧容器
docker-compose down -v || true

# 2. 启动基础服务 + Raft 节点（按你的 compose 实际服务名改）
docker-compose up -d api-gateway appliance-service electronics-service fresh-service food-service logger-service
docker-compose up -d raft-node1 raft-node2 raft-node3 raft-node4 raft-node5

echo "[Test1] Waiting 8s for election to converge..."
sleep 8

echo "[Test1] Use client to connect to Node1 (localhost:6001)"
python raft_client.py --host localhost --port 6001 --category kitchen --subcategory refrigerator --item 1

echo "[Test1] Check logs for leader election:"
docker-compose logs raft-node1 raft-node2 raft-node3 raft-node4 raft-node5 | grep "wins election" || echo "No 'wins election' found yet (maybe already printed earlier)."

echo "=== Test 1 Done ==="

