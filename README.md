# distributed_system_hw3

# 📦 Distributed Warehouse Management System with Raft

This project integrates a simplified **Raft consensus algorithm** (leader election + full-log replication) into a **gRPC-based distributed warehouse management system**.  
The system ensures fault-tolerant leadership, consistent log replication, and reliable execution of operations across multiple warehouse nodes.

---

## 🔧 1. Build All Docker Services

Before running the system, build the Docker images:

```bash
cd ./raft/Mini-Distributed-Warehouse-Management-System
docker-compose build
```

---

## 🔧 2. Start the Entire Distributed System

Start all microservices and Raft nodes:

```bash
docker-compose up
```

## 🔧 3. Running Test Scripts

Five test scripts are provided for validating the Raft implementation.
Test 1 — Normal Leader Election
```bash
sh test1_normal_election.sh
```

Test 2 — Kill Leader & Trigger Re-election
```bash
sh test2_kill_leader.sh
```

Test 3 — New Node Joining the Cluster
```bash
sh test3_new_node_join.sh
```

Test 4 — Log Replication Consistency
```bash
sh test4_log_replication.sh
```

Test 5 — Multiple Concurrent Clients
```bash
sh test5_multi_client.sh
```

# Distributed Warehouse Management System (with Two-Phase Commit)

This project implements a distributed warehouse management system using **gRPC**, **Docker Compose**, and the **Two-Phase Commit (2PC)** protocol to ensure consistent distributed transactions across warehouse nodes.
### ✅ Full Two-Phase Commit (2PC) Protocol  
Implemented following the classical architecture:

- **Voting Phase** — `VoteOrder`  
- **Decision Phase** — `PlaceOrder` (commit or abort)

Participants return:
- `VOTE_COMMIT` → ready to commit  
- `VOTE_ABORT` → insufficient stock or error  

### ✅ Fully containerized system  
All services run as separate Docker containers managed with `docker-compose`.

---

## System Services

- **api-gateway** – 2PC coordinator  
- **food-service** – mid-layer service  
- **electronics-service** – mid-layer service  
- **fresh-service** – storage node (participant)  
- **appliance-service** – storage node (participant)  
- **logger-service** – centralized logging  
- **test-client** – test program for 2PC commit/abort validation  

---

## How to Build and Run

### 1. Build images

```bash
cd ./2pc/Mini-Distributed-Warehouse-Management-System
docker-compose build
```

### 2. Start all services

```bash
docker-compose up
```

## Testing 2PC

A simplified test script `test_client.py` performs two validations:

### ✔ COMMIT Scenario (small order)

- All participants vote **VOTE_COMMIT**
- Coordinator enters the **decision phase**
- Order is **committed** and inventory is **updated**

### ✔ ABORT Scenario (large order)

- Participant detects **insufficient stock**
- Returns **VOTE_ABORT**
- Coordinator immediately **aborts** the transaction
- **No** inventory change occurs






