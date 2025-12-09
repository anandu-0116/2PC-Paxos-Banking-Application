# Sharded Banking System — README

This directory contains my implementation of a distributed, sharded banking application. The system guarantees consistency across shards using **Two-Phase Commit (2PC)** and within shards using **Stable-Leader Paxos**.

This implementation features **Two-Phase Locking (2PL)** for concurrency control, **SmallBank Benchmarking**, and a **Dynamic Resharding** mechanism based on Hypergraph Partitioning to minimize cross-shard transactions.

---

## Requirements

- Go 1.21+
- SQLite driver for Go: `github.com/mattn/go-sqlite3`
- Protobuf Compiler (protoc) and Go plugins

---

## How to Run

### 1) Start Servers

The system consists of 9 nodes divided into 3 clusters (shards):
- **Cluster 1:** Nodes 1, 2, 3 (Leader: n1)
- **Cluster 2:** Nodes 4, 5, 6 (Leader: n4)
- **Cluster 3:** Nodes 7, 8, 9 (Leader: n7)

I have provided a helper script `run_cluster.sh` that kills any existing processes, builds the server binary, and launches all 9 nodes in the background.

From the project's root directory:

```sh
# Make the script executable (only needed once)
chmod +x run_cluster.sh

# Start the cluster
./run_cluster.sh
```

Each node stores its persistent state (accounts and paxos logs) in `node_<id>.db` (SQLite).

### 2) Start the Client

Once the servers are running, compile and run the interactive client. You can specify an input CSV file (default is `tests.csv`):

```sh
# Build the client
go build -o bin/client ./cmd/client

# Run the client
./bin/client -input=tests.csv
```

### 3) Client Menu

The client reads the CSV file and executes "Test Sets". After each set, you can use the interactive menu:

- `PrintDB`: Shows the committed balances for all accounts across all 9 nodes. If a node is crashed or holding a lock, it returns the stable value from the WAL (Write-Ahead Log) to prevent dirty reads.

- `PrintView`: Displays the history of all View Changes (Leader Elections) that occurred during the test case, formatted as <NEW-VIEW, b, AcceptLog>.

- `PrintReshard`: Triggers the offline hypergraph partitioning algorithm. It calculates the optimal shard placement based on the transaction history of the last set, moves the accounts, and updates the client's routing map.

- `PrintBalance(id)`: Queries all nodes in the target cluster for a specific account ID to verify replication consistency.

- `Performance`: Displays the throughput and average latency for the most recently executed test set.

- `next`: Proceeds to the next test set in the CSV.

- `quit`: Exits the client.

To stop the servers after you are done:

```sh
pkill -f bin/server
```

## How to Run (SmallBank Benchmark)

This project includes a high-throughput benchmark client that simulates the standard SmallBank workload.

Run the benchmark tool from cmd/benchmark/main.go. You can configure the number of clients, total transactions, cross-shard ratio, and data skew.

```sh
go run cmd/benchmark/main.go -c 20 -n 1000 -rw 0.85 -cross 0.5 -skew 1.1
```

**Parameters**
- `-c`: Number of concurrent clients (default 10)
- `-n`: Total number of transactions to execute (default 1000)

- `-rw`: Ratio of Read-Write transactions (e.g., 0.85 = 85% writes, 15% reads)

- `-cross`: Ratio of cross-shard transactions (e.g., 0.5 = 50% cross-shard)

- `-skew`: Zipfian skew parameter (0.0 = Uniform, > 1.0 = Skewed)

## What I Implemented (High-Level)

### 1) Intra-Shard Transactions (Stable-Leader Paxos)

Within each cluster (e.g., n1, n2, n3), consistency is maintained via Multi-Paxos.

- **Stable Leader**: A designated leader (e.g., n1) handles all requests. If it fails, a randomized election timeout triggers a new election.

- **Log Merging**: During a view change, the new leader merges logs from a quorum of followers. It resolves conflicts by prioritizing entries with higher ballot numbers, and crucially, upgrading PREPARE entries to COMMIT if a peer has already committed that slot.

- **Re-Execution**: Upon winning an election, the new leader re-applies any pending 2PC Commit/Abort entries to ensure locks are released, preventing system deadlocks.

### 2) Cross-Shard Transactions (Two-Phase Commit)

Transactions spanning multiple shards (e.g., Transfer from Cluster 1 to Cluster 2) use 2PC.

- **Coordinator**: The leader of the sender's shard acts as the Coordinator.

- **Participant**: The leader of the receiver's shard acts as the Participant.

- **Phase 1 (Prepare)**: Both clusters persist the intent to commit. They acquire 2PL (Two-Phase Locks) on the affected accounts and write the old values to a WAL (Write-Ahead Log).

- **Phase 2 (Commit/Abort)**: Based on the participant's reply (or timeout), the coordinator decides. The decision is replicated via Paxos in both clusters. Upon commit, locks are released and WAL logs are discarded.

### 3) Concurrency Control & Isolation

- **2PL**: Strict Two-Phase Locking ensures serializability. Transactions wait (with timeout/retry) if they encounter a lock.

- **Read Committed Debugging**: The PrintDB command provides a clean view of the system. Even if a node crashes mid-transaction (holding a lock), PrintDB uses the WAL to show the "safe" pre-transaction state, effectively hiding dirty writes.

### 4) Dynamic Resharding (Hypergraph Partitioning)

To optimize performance, the system can dynamically move accounts between shards.

- **Hypergraph Model**: Transactions are modeled as hyperedges connecting account vertices.

- **Partitioning**: The PrintReshard command uses a greedy heuristic to minimize "cut edges" (cross-shard transactions) while balancing load.

- **Migration**: The system performs live migration of accounts (`MigrateExport` -> `MigrateImport`) and broadcasts `UpdateShardMap` to all nodes and the client to update routing tables.

### 5) SmallBank Benchmark

The benchmark client generates a realistic mix of banking operations. 

## Acknowledgements

I used AI assistants (**OpenAI GPT-5** and **Gemini 2.5 Pro**) to help with some helper functions, brainstorm edge cases, timer interactions, and for drafting documentation. All design choices, implementation, and testing are my own.