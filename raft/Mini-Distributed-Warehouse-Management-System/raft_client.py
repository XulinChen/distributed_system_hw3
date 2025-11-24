#!/usr/bin/env python3
import json
import argparse
import grpc

import raft_pb2
import raft_pb2_grpc


def send_operation(host, port, operation_json):
    addr = f"{host}:{port}"
    channel = grpc.insecure_channel(addr)
    stub = raft_pb2_grpc.RaftServiceStub(channel)

    print(f"[Client] Sending operation to {addr}")
    print("Node client sends RPC HandleClient to Node ?")

    req = raft_pb2.ClientRequest(operation=operation_json)
    reply = stub.HandleClient(req)
    print(f"[Client] Reply: success={reply.success}, message={reply.message}, leader_id={reply.leader_id}")
    return reply


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", type=str, default="localhost", help="Raft node host")
    parser.add_argument("--port", type=int, default=6001, help="Raft node port")
    parser.add_argument("--category", type=str, default="kitchen")
    parser.add_argument("--subcategory", type=str, default="refrigerator")
    parser.add_argument("--item", type=int, default=1)
    parser.add_argument("--count", type=int, default=1, help="How many operations to send")
    args = parser.parse_args()

    op = {
        "type": "place_order",
        "category": args.category,
        "subcategory": args.subcategory,
        "item": args.item,
    }
    op_str = json.dumps(op)

    for i in range(args.count):
        print(f"\n[Client] === Operation #{i+1} ===")
        reply = send_operation(args.host, args.port, op_str)
        # 如果不是 leader，自动重定向一次
        if not reply.success and reply.leader_id > 0:
            leader_id = reply.leader_id
            leader_port = 6000 + leader_id   # 假设 Node i 对应 6000+i
            print(f"[Client] Redirect to leader Node {leader_id} (port {leader_port})")
            send_operation(args.host, leader_port, op_str)


if __name__ == "__main__":
    main()
