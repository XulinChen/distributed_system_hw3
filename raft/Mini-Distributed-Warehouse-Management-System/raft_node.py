#!/usr/bin/env python3
"""
Raft 节点实现（简化版）——集成到你的仓库管理系统中。

- 使用 raft.proto 定义的 RaftService
- 用 warehouse.OrderService (api_gateway.py, 端口 50050) 作为业务层
- 通过 Raft 日志复制 place_order 操作

启动参数示例（docker-compose 里会用）:
  python raft_node.py --id 1 --port 6001 \
      --peer 2=raft-node2:6002 --peer 3=raft-node3:6003 ...

注意：
- 所有 Raft RPC 都会打印：
  客户端: Node <id> sends RPC <rpc_name> to Node <id>
  服务器: Node <id> runs RPC <rpc_name> called by Node <id>
"""

import argparse
import json
import random
import threading
import time
from concurrent import futures

import grpc

import raft_pb2
import raft_pb2_grpc
import warehouse_pb2
import warehouse_pb2_grpc


HEARTBEAT_INTERVAL = 1.0               # 1 秒
ELECTION_TIMEOUT_MIN = 1.5             # [1.5, 3] 秒
ELECTION_TIMEOUT_MAX = 3.0


class RaftState:
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class RaftNode(raft_pb2_grpc.RaftServiceServicer):
    def __init__(self, node_id, peers, port,
                 api_gateway_host="api-gateway", api_gateway_port=50050):
        """
        :param node_id: 当前节点 ID（int）
        :param peers:   dict[int, str] 其他节点 id -> "host:port"
        :param port:    当前节点监听端口（字符串，比如 "6001"）
        """
        self.node_id = node_id
        self.peers = peers
        self.port = port

        # 业务层：API Gateway (OrderService)
        self.api_gateway_host = api_gateway_host
        self.api_gateway_port = api_gateway_port

        # Raft 元数据
        self.current_term = 0
        self.voted_for = None
        self.state = RaftState.FOLLOWER

        # 日志 & 提交进度
        self.log = []           # list[raft_pb2.LogEntry]
        self.commit_index = 0   # c
        self.last_applied = 0

        # leader 信息
        self.leader_id = None

        # 计时器
        self.election_timeout = self._random_election_timeout()
        self.last_heartbeat_time = time.time()

        # 互斥锁
        self.lock = threading.Lock()

        # gRPC server
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        raft_pb2_grpc.add_RaftServiceServicer_to_server(self, self.server)
        self.server.add_insecure_port(f"[::]:{self.port}")

    # ========== 工具函数 ==========

    def _random_election_timeout(self):
        return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

    def _reset_election_timer(self):
        self.election_timeout = self._random_election_timeout()
        self.last_heartbeat_time = time.time()

    def _print_client_rpc(self, rpc_name, target_id):
        # 题目要求：客户端打印
        print(f"Node {self.node_id} sends RPC {rpc_name} to Node {target_id}")

    def _print_server_rpc(self, rpc_name, caller_id):
        # 题目要求：服务器端打印
        print(f"Node {self.node_id} runs RPC {rpc_name} called by Node {caller_id}")

    # ========== RPC: RequestVote ==========

    def RequestVote(self, request, context):
        caller_id = request.candidate_id
        self._print_server_rpc("RequestVote", caller_id)

        with self.lock:
            if request.term > self.current_term:
                # 发现更高 term，转为 follower
                self.current_term = request.term
                self.state = RaftState.FOLLOWER
                self.voted_for = None

            vote_granted = False
            if request.term == self.current_term:
                if self.voted_for is None or self.voted_for == request.candidate_id:
                    vote_granted = True
                    self.voted_for = request.candidate_id
                    self._reset_election_timer()

            reply = raft_pb2.RequestVoteReply(
                term=self.current_term,
                vote_granted=vote_granted,
                from_id=self.node_id,
            )
            return reply

    # ========== RPC: AppendEntries（心跳 + 日志复制） ==========

    def AppendEntries(self, request, context):
        caller_id = request.leader_id
        self._print_server_rpc("AppendEntries", caller_id)

        with self.lock:
            if request.term >= self.current_term:
                # 接受 leader / 心跳
                self.current_term = request.term
                self.state = RaftState.FOLLOWER
                self.leader_id = request.leader_id
                self._reset_election_timer()

                # Q4: 全量日志覆盖 & commit_index 处理
                self.log = list(request.log)
                self._apply_log_up_to(request.commit_index)
                self.commit_index = request.commit_index

                success = True
            else:
                success = False

            reply = raft_pb2.AppendEntriesReply(
                term=self.current_term,
                success=success,
                from_id=self.node_id,
            )
            return reply

    # ========== RPC: HandleClient（客户端请求） ==========

    def HandleClient(self, request, context):
        # 对于外部 client，这里 caller_id 无法识别，用自己 id 记录一下
        self._print_server_rpc("HandleClient", self.node_id)

        with self.lock:
            if self.state != RaftState.LEADER:
                # 非 leader，返回 leader id，让 client 重定向
                return raft_pb2.ClientReply(
                    success=False,
                    message="Not leader, please contact leader",
                    leader_id=self.leader_id if self.leader_id is not None else -1,
                )

            # 是 leader：将 operation 直接写入日志
            new_index = len(self.log) + 1
            entry = raft_pb2.LogEntry(
                term=self.current_term,
                index=new_index,
                operation=request.operation,  # 保留原始字符串（建议用 JSON）
            )
            self.log.append(entry)

            return raft_pb2.ClientReply(
                success=True,
                message=f"Operation appended as index {new_index}, will be committed via Raft",
                leader_id=self.node_id,
            )

    # ========== 应用日志到业务层（调用 API Gateway / OrderService） ==========

    def _apply_log_up_to(self, index):
        """
        Q4 要求：Follower/Leader 在 commit 时执行操作。
        这里我们将 LogEntry.operation 解析为 JSON，然后调用 API Gateway 的 PlaceOrder。
        JSON 格式约定示例：
          {
            "type": "place_order",
            "category": "kitchen",
            "subcategory": "refrigerator",
            "item": 1
          }
        """
        while self.last_applied < index and self.last_applied < len(self.log):
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            print(f"[Node {self.node_id}] Apply log index {entry.index}, term {entry.term}, raw operation={entry.operation}")

            try:
                data = json.loads(entry.operation)
            except json.JSONDecodeError:
                print(f"[Node {self.node_id}] operation is not valid JSON, skip")
                continue

            op_type = data.get("type")
            if op_type == "place_order":
                category = data.get("category", "")
                subcategory = data.get("subcategory", "")
                item = int(data.get("item", 0))

                try:
                    # 调用现有 API Gateway (OrderService)
                    channel = grpc.insecure_channel(f"{self.api_gateway_host}:{self.api_gateway_port}")
                    stub = warehouse_pb2_grpc.OrderServiceStub(channel)
                    req = warehouse_pb2.OrderRequest(
                        category=category,
                        subcategory=subcategory,
                        item=item,
                    )
                    print(f"[Node {self.node_id}] (ApplyLog) sending PlaceOrder to API Gateway: {category}/{subcategory}, item={item}")
                    resp = stub.PlaceOrder(req)
                    print(f"[Node {self.node_id}] (ApplyLog) PlaceOrder result: status={resp.status}, left={resp.left}")
                except Exception as e:
                    print(f"[Node {self.node_id}] (ApplyLog) error calling API Gateway: {e}")
            else:
                # 其他类型可以以后扩展
                print(f"[Node {self.node_id}] Unknown op_type={op_type}, skip")

    # ========== 选举相关 ==========

    def _start_election(self):
        with self.lock:
            self.state = RaftState.CANDIDATE
            self.current_term += 1
            self.voted_for = self.node_id
            self._reset_election_timer()
            current_term = self.current_term

        votes = 1  # 自己的票
        total_nodes = len(self.peers) + 1
        majority = total_nodes // 2 + 1

        def request_vote_from(peer_id, address):
            nonlocal votes
            try:
                channel = grpc.insecure_channel(address)
                stub = raft_pb2_grpc.RaftServiceStub(channel)
                req = raft_pb2.RequestVoteRequest(
                    term=current_term,
                    candidate_id=self.node_id,
                )
                self._print_client_rpc("RequestVote", peer_id)
                reply = stub.RequestVote(req, timeout=0.5)

                with self.lock:
                    if reply.term > self.current_term:
                        self.current_term = reply.term
                        self.state = RaftState.FOLLOWER
                        self.voted_for = None
                    if reply.vote_granted and self.state == RaftState.CANDIDATE and self.current_term == current_term:
                        votes += 1
            except Exception as e:
                print(f"[Node {self.node_id}] RequestVote to Node {peer_id} failed: {e}")

        threads = []
        for pid, addr in self.peers.items():
            t = threading.Thread(target=request_vote_from, args=(pid, addr), daemon=True)
            t.start()
            threads.append(t)

        time.sleep(0.7)

        with self.lock:
            if self.state == RaftState.CANDIDATE and self.current_term == current_term and votes >= majority:
                print(f"[Node {self.node_id}] wins election in term {self.current_term} with {votes} votes")
                self.state = RaftState.LEADER
                self.leader_id = self.node_id
            else:
                if self.state == RaftState.CANDIDATE:
                    print(f"[Node {self.node_id}] election failed in term {current_term}, votes={votes}")
                    self.state = RaftState.FOLLOWER

    def _election_loop(self):
        while True:
            time.sleep(0.1)
            with self.lock:
                if self.state == RaftState.LEADER:
                    continue
                elapsed = time.time() - self.last_heartbeat_time
                timeout = self.election_timeout

            if elapsed >= timeout:
                print(f"[Node {self.node_id}] election timeout (>{timeout:.2f}s), starting election")
                self._start_election()

    # ========== 心跳 & 日志复制 ==========

    def _heartbeat_loop(self):
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            with self.lock:
                if self.state != RaftState.LEADER:
                    continue
                term = self.current_term
                log_snapshot = list(self.log)
                commit_index = self.commit_index

            self._broadcast_append_entries(term, log_snapshot, commit_index)

    def _broadcast_append_entries(self, term, log_snapshot, commit_index):
        acks = 1  # leader 自己
        total_nodes = len(self.peers) + 1
        majority = total_nodes // 2 + 1

        def send_to_peer(peer_id, address):
            nonlocal acks
            try:
                channel = grpc.insecure_channel(address)
                stub = raft_pb2_grpc.RaftServiceStub(channel)
                req = raft_pb2.AppendEntriesRequest(
                    term=term,
                    leader_id=self.node_id,
                    log=log_snapshot,
                    commit_index=commit_index,
                )
                self._print_client_rpc("AppendEntries", peer_id)
                reply = stub.AppendEntries(req, timeout=0.5)

                with self.lock:
                    if reply.term > self.current_term:
                        self.current_term = reply.term
                        self.state = RaftState.FOLLOWER
                        self.leader_id = None
                    elif reply.success and self.state == RaftState.LEADER and self.current_term == term:
                        acks += 1
            except Exception as e:
                print(f"[Node {self.node_id}] AppendEntries to Node {peer_id} failed: {e}")

        threads = []
        for pid, addr in self.peers.items():
            t = threading.Thread(target=send_to_peer, args=(pid, addr), daemon=True)
            t.start()
            threads.append(t)

        time.sleep(0.7)

        with self.lock:
            if self.state == RaftState.LEADER and self.current_term == term and acks >= majority:
                old_commit = self.commit_index
                new_commit = len(self.log)
                if new_commit > old_commit:
                    print(f"[Node {self.node_id}] commit log from {old_commit + 1} to {new_commit}")
                    self.commit_index = new_commit
                    self._apply_log_up_to(self.commit_index)

    # ========== 启动 ==========

    def start(self):
        print(f"[Node {self.node_id}] starting Raft node on port {self.port}, API Gateway={self.api_gateway_host}:{self.api_gateway_port}")
        self.server.start()

        threading.Thread(target=self._election_loop, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"[Node {self.node_id}] shutting down")
            self.server.stop(0)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True, help="Node id")
    parser.add_argument("--port", type=int, required=True, help="Listening port")
    parser.add_argument("--peer", action="append", default=[], help="peer format: id=host:port")
    parser.add_argument("--api-gateway-host", type=str, default="api-gateway")
    parser.add_argument("--api-gateway-port", type=int, default=50050)
    args = parser.parse_args()

    peers = {}
    for p in args.peer:
        nid, addr = p.split("=")
        peers[int(nid)] = addr

    node = RaftNode(
        node_id=args.id,
        peers=peers,
        port=str(args.port),
        api_gateway_host=args.api_gateway_host,
        api_gateway_port=args.api_gateway_port,
    )
    node.start()


if __name__ == "__main__":
    main()
