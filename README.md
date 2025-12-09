# Distributed Systems Project – Sharded Banking with 2PC & Paxos

## Student Information
- **Name:** Anandapadmanabhan Santhosh
- **Email:** anandapadmanabh.santhosh@stonybrook.edu
- **SBU ID:** 116633073

## Course
**CSE 535: Distributed Systems — Fall 2025**

## Project Layout
All implementation code is in this directory, organized by Go packages (`api`, `cmd`, `pkg`).

- **Core Node Logic:** `pkg/node/` (Paxos, 2PC, RPC handlers)
- **Data Definitions:** `pkg/defs/` (Structs for WAL, LockTable, ShardData)
- **Configuration:** `pkg/config/` (Cluster mapping, Ports)
- **Test Harness Client:** `cmd/client/main.go` (Interactive Shell)
- **Benchmark Client:** `cmd/benchmark/main.go` (SmallBank Workload)
- **Server Entrypoint:** `cmd/server/main.go`
- **Proto Definitions:** `banking/api/`