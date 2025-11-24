#!/usr/bin/env bash
set -e

echo "=== Test 5: Multiple Concurrent Clients ==="

# 假设集群已在运行（比如先执行 Test1）

NUM_CLIENTS=5
OPS_PER_CLIENT=3

echo "[Test5] Start ${NUM_CLIENTS} concurrent clients, each sending ${OPS_PER_CLIENT} operations"

for i in $(seq 1 ${NUM_CLIENTS}); do
  echo "[Test5] Launch client #${i}"
  python raft_client.py \
    --host localhost \
    --port 6001 \
    --category kitchen \
    --subcategory refrigerator \
    --item ${i} \
    --count ${OPS_PER_CLIENT} \
    > "client_${i}.log" 2>&1 &
done

echo "[Test5] Waiting for all clients to finish..."
wait

echo "[Test5] All clients finished. Summary of client logs:"
for i in $(seq 1 ${NUM_CLIENTS}); do
  echo "----- client_${i}.log -----"
  tail -n 5 "client_${i}.log" || true
done

echo "[Test5] Check ApplyLog outputs in Raft nodes:"
docker-compose logs raft-node1 raft-node2 raft-node3 raft-node4 raft-node5 | grep "Apply log" || echo "No 'Apply log' lines found."

echo "=== Test 5 Done ==="

